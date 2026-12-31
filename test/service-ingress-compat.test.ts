import { describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import {
  createServiceIngress,
  type ServiceCaller,
  serviceCaller,
} from '../packages/client/src/server.ts';
import { NodeIdSchema } from '../packages/contracts/src/protocol/identity.ts';
import {
  type CallerProcess,
  ServiceIdSchema,
  ServiceOperationIdSchema,
  ServiceRequestPayloadSchema,
  ServiceRevisionSchema,
} from '../packages/contracts/src/service/contracts.ts';
import type { ServiceDescriptor } from '../packages/contracts/src/service/policy-schema.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { serviceDeclarationChecks } from '../packages/runtime/src/cli/declaration-checks.ts';
import { nodeChecks } from '../packages/runtime/src/cli/doctor-node.ts';
import { DoctorReportSchema } from '../packages/runtime/src/cli/doctor-report.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { serviceTraceRecords } from '../packages/runtime/src/service/trace-schema.ts';
import { brokerConfig, brokerLane, freePort, until } from './support.ts';

const CLI_MAIN = resolve(import.meta.dir, '../packages/runtime/src/cli/main.ts');

const UNARY_LIMITS = { requestBytes: 16_384, responseBytes: 16_384, timeoutMs: 5_000 };
const STREAM_LIMITS = {
  requestBytes: 16_384,
  responseBytes: 1_048_576,
  timeoutMs: 5_000,
};

/** Exact strict v1 ingress schema shipped in published `@stitchwire/client 0.41.0` (no `callerProcess`). */
const Legacy041ServiceIngressSchema = z.strictObject({
  v: z.literal(1),
  id: z.uuid(),
  caller: NodeIdSchema,
  device: z.literal(true).optional(),
  service: ServiceIdSchema,
  revision: ServiceRevisionSchema,
  operation: ServiceOperationIdSchema,
  payload: ServiceRequestPayloadSchema,
});

function createLegacy041Ingress(
  descriptor: ServiceDescriptor,
  handler: (operationPath: string, payload: string) => Response | Promise<Response>,
  counters: { envelopeRefusals: number; handlerCalls: number },
): (request: Request) => Promise<Response> {
  const operations = new Map(descriptor.operations.map((op) => [op.id, op]));
  const refusal = (detail: string) =>
    Response.json({ error: 'invalid-request', detail }, { status: 400 });
  return async (request) => {
    if (request.method !== 'POST') return refusal('service requests are POST envelopes');
    let json: unknown;
    try {
      json = JSON.parse(await request.text());
    } catch {
      return refusal('service envelope is not JSON');
    }
    const parsed = Legacy041ServiceIngressSchema.safeParse(json);
    if (!parsed.success) {
      counters.envelopeRefusals += 1;
      return refusal('service envelope is not a version 1 ingress');
    }
    const call = parsed.data;
    if (call.service !== descriptor.service) return refusal('service is not served here');
    if (call.revision !== descriptor.revision)
      return refusal('service revision is not served here');
    const operation = operations.get(call.operation);
    if (operation === undefined) return refusal('operation is not declared');
    counters.handlerCalls += 1;
    return handler(operation.path, call.payload);
  };
}

function makeDescriptor(service: string, revision = 'r1'): ServiceDescriptor {
  return {
    service,
    revision,
    maxInflight: 8,
    operations: [
      {
        id: 'ping',
        path: '/ping',
        effect: 'read',
        limits: UNARY_LIMITS,
        response: { kind: 'unary' },
      },
      {
        id: 'mutate',
        path: '/mutate',
        effect: 'write',
        limits: UNARY_LIMITS,
        response: { kind: 'unary' },
      },
      {
        id: 'stream',
        path: '/stream',
        effect: 'read',
        limits: STREAM_LIMITS,
        response: { kind: 'stream', lifetimeMs: 15_000, idleTimeoutMs: 5_000 },
      },
    ],
  };
}

async function runCli(
  args: string[],
): Promise<{ readonly code: number; readonly stdout: string; readonly stderr: string }> {
  const proc = Bun.spawn([process.execPath, CLI_MAIN, ...args], {
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { code, stdout, stderr };
}

describe('service ingress compatibility with published @stitchwire/client 0.41.0', () => {
  test('0.41.0 service answers unary & stream calls from a callerProcess-sending node, caches fallback per socket inode, and receives callerProcess immediately after in-place socket upgrade', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ingress-compat-'));
    const port = freePort();
    const tokens = {
      caller: 'compat-caller-token'.padEnd(40, 'c'),
      target: 'compat-target-token'.padEnd(40, 't'),
    };
    const descriptor = makeDescriptor('example.legacy');
    const descriptorPath = join(root, 'descriptor.json');
    const serviceSock = join(root, 'legacy.sock');
    writeFileSync(descriptorPath, JSON.stringify(descriptor));

    const legacyCounters = { envelopeRefusals: 0, handlerCalls: 0 };
    let ownerServer = bindUnixSocket({ path: serviceSock, mode: 0o600 }, (unix) =>
      Bun.serve({
        unix,
        fetch: createLegacy041Ingress(
          descriptor,
          (opPath) => {
            if (opPath === '/stream') {
              return new Response('chunk-1\nchunk-2\n', {
                headers: { 'content-type': 'text/plain' },
              });
            }
            return Response.json({ ok: true, opPath, mode: 'legacy-041' });
          },
          legacyCounters,
        ),
      }),
    );

    const grants = [
      {
        caller: 'caller',
        target: 'target',
        service: 'example.legacy',
        scope: { kind: 'service-read' as const },
      },
      {
        caller: 'caller',
        target: 'target',
        service: 'example.legacy',
        scope: { kind: 'operation' as const, operation: 'mutate' },
      },
    ];
    const broker = await startBroker(
      brokerConfig(tokens, {
        port,
        auditPath: join(root, 'broker-audit.jsonl'),
        serviceGrants: grants,
      }),
    );
    const callerSock = join(root, 'caller.sock');
    const targetSock = join(root, 'target.sock');
    const targetAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'target',
        brokers: brokerLane(port, tokens.target),
        agentSocket: targetSock,
        services: {
          bindings: [
            {
              service: 'example.legacy',
              descriptorPath,
              socketPath: serviceSock,
              endpointPath: '/invoke',
              maxInflight: 8,
              limits: UNARY_LIMITS,
              streamLimits: { responseBytes: 1_048_576, lifetimeMs: 15_000 },
            },
          ],
          grants,
        },
      }),
    );
    const callerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        brokers: brokerLane(port, tokens.caller),
        agentSocket: callerSock,
      }),
    );
    const callerClient = createWireClient({ socketPath: callerSock });
    const targetClient = createWireClient({ socketPath: targetSock });

    try {
      const ready = await until(async () => {
        const s = await callerClient.status();
        return s.connected && s.nodes.some((n) => n.nodeId === 'target' && n.online);
      }, 10_000);
      expect(ready).toBe(true);

      // 1. First write call from caller (with real kernel callerProcess) succeeds on 0.41.0 service
      //    after exactly 1 pre-handler schema refusal; handler runs ONCE (no double execution).
      const first = await callerClient.invokeService({
        to: 'target',
        service: 'example.legacy',
        revision: 'r1',
        operation: 'mutate',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(first.outcome).toMatchObject({
        status: 'response',
        httpStatus: 200,
      });
      expect(legacyCounters.envelopeRefusals).toBe(1);
      expect(legacyCounters.handlerCalls).toBe(1);

      // 2. Second call uses cached socket-inode legacy mode: ZERO extra 400 round-trip!
      const second = await callerClient.invokeService({
        to: 'target',
        service: 'example.legacy',
        revision: 'r1',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(second.outcome).toMatchObject({ status: 'response', httpStatus: 200 });
      expect(legacyCounters.envelopeRefusals).toBe(1);
      expect(legacyCounters.handlerCalls).toBe(2);

      // 3. Streaming operation also succeeds cleanly against 0.41.0 ingress.
      const streamChunks: string[] = [];
      for await (const item of callerClient.stream({
        to: 'target',
        source: {
          kind: 'service',
          service: 'example.legacy',
          revision: 'r1',
          operation: 'stream',
          payload: '{}',
        },
        timeoutMs: 5_000,
      })) {
        if (item.kind === 'chunk') {
          streamChunks.push(new TextDecoder().decode(item.data));
        } else if (item.kind === 'error') {
          throw new Error(`unexpected stream error: ${item.frame.detail}`);
        }
      }
      expect(streamChunks.join('')).toBe('chunk-1\nchunk-2\n');
      expect(legacyCounters.envelopeRefusals).toBe(1);

      // 4. Target /status names the service, and its health stays good: the calls are served.
      const legacyStatus = await targetClient.status();
      expect(legacyStatus.services.ingressRefusals).toHaveLength(1);
      expect(legacyStatus.services.ingressRefusals?.[0]).toMatchObject({
        service: 'example.legacy',
        legacyFallback: true,
        detail: 'service envelope is not a version 1 ingress',
      });
      expect(
        serviceDeclarationChecks(legacyStatus).filter(
          (c) => c.code === 'services.ingress',
        ),
      ).toEqual([
        {
          code: 'services.ingress',
          level: 'ok',
          detail: expect.stringContaining('example.legacy: rejected callerProcess'),
        },
      ]);

      // 5. Upgrade the service in place (rebind new Unix socket inode with new createServiceIngress)
      //    WITHOUT restarting the target agent -> next call immediately delivers callerProcess!
      ownerServer.stop(true);
      rmSync(serviceSock, { force: true });
      const seenCallers: ServiceCaller[] = [];
      const modernIngress = createServiceIngress({
        descriptor,
        handler: (request) => {
          const caller = serviceCaller({ req: request });
          if (caller !== undefined) seenCallers.push(caller);
          return Response.json({ ok: true, hasProcess: caller?.process !== null });
        },
      });
      ownerServer = bindUnixSocket({ path: serviceSock, mode: 0o600 }, (unix) =>
        Bun.serve({ unix, fetch: (request) => modernIngress(request) }),
      );

      const upgraded = await callerClient.invokeService({
        to: 'target',
        service: 'example.legacy',
        revision: 'r1',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(upgraded.outcome).toMatchObject({ status: 'response', httpStatus: 200 });
      expect(seenCallers).toHaveLength(1);
      const observedProc: CallerProcess | null = seenCallers[0]?.process ?? null;
      expect(observedProc).not.toBeNull();
      expect(observedProc?.pid).toBe(process.pid);

      // An updated service is no longer named.
      const upgradedStatus = await targetClient.status();
      expect(upgradedStatus.services.ingressRefusals).toBeUndefined();
    } finally {
      callerClient.close();
      targetClient.close();
      await callerAgent.stop();
      await targetAgent.stop();
      await broker.stop();
      ownerServer.stop(true);
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('unrecovered 400 invalid-request from service is logged as a failure with reason in agent audit journal and surfaced as fail in status & doctor', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ingress-refusal-log-'));
    const port = freePort();
    const tokens = {
      caller: 'refusal-caller-token'.padEnd(40, 'c'),
      target: 'refusal-target-token'.padEnd(40, 't'),
    };
    // Descriptor on disk advertises r1 while the live service process serves r2 -> real 400 invalid-request.
    const diskDescriptor = makeDescriptor('example.mismatch', 'r1');
    const liveDescriptor = makeDescriptor('example.mismatch', 'r2');
    const descriptorPath = join(root, 'descriptor.json');
    const serviceSock = join(root, 'mismatch.sock');
    const targetSock = join(root, 'target.sock');
    const targetAuditPath = `${targetSock}.service-audit.jsonl`;
    writeFileSync(descriptorPath, JSON.stringify(diskDescriptor));

    let serveMatching = false;
    const mismatchIngress = createServiceIngress({
      descriptor: liveDescriptor,
      handler: () => Response.json({ ok: true }),
    });
    const matchIngress = createServiceIngress({
      descriptor: diskDescriptor,
      handler: () => Response.json({ ok: true }),
    });
    const ownerServer = bindUnixSocket({ path: serviceSock, mode: 0o600 }, (unix) =>
      Bun.serve({
        unix,
        fetch: (request) =>
          serveMatching ? matchIngress(request) : mismatchIngress(request),
      }),
    );

    const grants = [
      {
        caller: 'caller',
        target: 'target',
        service: 'example.mismatch',
        scope: { kind: 'service-read' as const },
      },
    ];
    const broker = await startBroker(
      brokerConfig(tokens, {
        port,
        auditPath: join(root, 'broker-audit.jsonl'),
        serviceGrants: grants,
      }),
    );
    const callerSock = join(root, 'caller.sock');
    const targetAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'target',
        brokers: brokerLane(port, tokens.target),
        agentSocket: targetSock,
        services: {
          bindings: [
            {
              service: 'example.mismatch',
              descriptorPath,
              socketPath: serviceSock,
              endpointPath: '/invoke',
              maxInflight: 8,
              limits: UNARY_LIMITS,
            },
          ],
          grants,
        },
      }),
    );
    const callerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        brokers: brokerLane(port, tokens.caller),
        agentSocket: callerSock,
      }),
    );
    const callerClient = createWireClient({ socketPath: callerSock });
    const targetClient = createWireClient({ socketPath: targetSock });

    try {
      const ready = await until(async () => {
        const s = await callerClient.status();
        return s.connected && s.nodes.some((n) => n.nodeId === 'target' && n.online);
      }, 10_000);
      expect(ready).toBe(true);

      for (let i = 0; i < 2; i += 1) {
        const refused = await callerClient.invokeService({
          to: 'target',
          service: 'example.mismatch',
          revision: 'r1',
          operation: 'ping',
          payload: '{}',
          timeoutMs: 5_000,
        });
        expect(refused.outcome).toMatchObject({
          status: 'response',
          httpStatus: 400,
        });
      }

      const AuditFrameSchema = z.object({
        event: z.record(z.string(), z.unknown()),
      });
      const hasTerminal = await until(() => {
        try {
          const text = readFileSync(targetAuditPath, 'utf8').trim();
          if (text.length === 0) return false;
          const evs = text
            .split('\n')
            .filter((line) => line.length > 0)
            .map((line) => AuditFrameSchema.parse(JSON.parse(line)).event);
          return serviceTraceRecords(evs).some(
            (ev) => ev.service === 'example.mismatch' && ev.phase === 'terminal',
          );
        } catch {
          return false;
        }
      }, 5_000);
      expect(hasTerminal).toBe(true);
      const rawEvents = readFileSync(targetAuditPath, 'utf8')
        .trim()
        .split('\n')
        .filter((line) => line.length > 0)
        .map((line) => AuditFrameSchema.parse(JSON.parse(line)).event);
      const expanded = serviceTraceRecords(rawEvents);
      const terminal = expanded.find(
        (ev) => ev.service === 'example.mismatch' && ev.phase === 'terminal',
      );
      expect(terminal).toBeDefined();
      expect(terminal?.outcome).toBe('invalid-request');
      expect(terminal?.detail).toBe('service revision is not served here');

      // Status and doctor report the refusal as a failure with reason and count.
      const badStatus = await targetClient.status();
      expect(badStatus.services.ingressRefusals).toEqual([
        expect.objectContaining({
          service: 'example.mismatch',
          detail: 'service revision is not served here',
          count: 2,
        }),
      ]);
      const doctorCheck = nodeChecks(badStatus, join(root, 'node.json')).find(
        (c) => c.code === 'services.ingress',
      );
      expect(doctorCheck).toMatchObject({
        code: 'services.ingress',
        level: 'fail',
      });
      expect(doctorCheck?.detail).toContain('service revision is not served here');

      // `stitchwire status` CLI also prints the refusal reason visibly.
      const statusCli = Bun.spawn([process.execPath, CLI_MAIN, 'status'], {
        env: { ...Bun.env, STITCHWIRE_AGENT_SOCKET: targetSock },
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const statusOut = await new Response(statusCli.stdout).text();
      expect(await statusCli.exited).toBe(0);
      expect(statusOut).toContain('services.ingress');
      expect(statusOut).toContain('service revision is not served here');

      // Once the service recovers and answers 200, status clears the refusal.
      serveMatching = true;
      const recovered = await callerClient.invokeService({
        to: 'target',
        service: 'example.mismatch',
        revision: 'r1',
        operation: 'ping',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(recovered.outcome).toMatchObject({ status: 'response', httpStatus: 200 });
      const okStatus = await targetClient.status();
      expect(okStatus.services.ingressRefusals).toBeUndefined();

      // Stopping targetAgent flushes the windowed service-summary; verify the summary also carries
      // outcome='invalid-request', detail, and permanence='permanent'.
      await targetAgent.stop();
      const flushedEvents = readFileSync(targetAuditPath, 'utf8')
        .trim()
        .split('\n')
        .filter((line) => line.length > 0)
        .map((line) => AuditFrameSchema.parse(JSON.parse(line)).event);
      const summary = flushedEvents.find(
        (ev) =>
          ev.kind === 'service-summary' &&
          ev.service === 'example.mismatch' &&
          ev.outcome === 'invalid-request',
      );
      expect(summary).toMatchObject({
        outcome: 'invalid-request',
        detail: 'service revision is not served here',
        permanence: 'permanent',
        count: 2,
        fullCount: 1,
      });
    } finally {
      callerClient.close();
      targetClient.close();
      await callerAgent.stop();
      await targetAgent.stop();
      await broker.stop();
      ownerServer.stop(true);
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('pre-install `stitchwire doctor --services` identifies 0.41.0 vs modern services without a running agent and without calling any handler', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-doctor-services-'));
    const servicesDropDir = join(root, 'services.d');
    mkdirSync(servicesDropDir, { recursive: true });

    const legacyDesc = makeDescriptor('example.legacy');
    const modernDesc = makeDescriptor('example.modern');
    const downDesc = makeDescriptor('example.down');
    const legacyDescPath = join(root, 'legacy-desc.json');
    const modernDescPath = join(root, 'modern-desc.json');
    const downDescPath = join(root, 'down-desc.json');
    writeFileSync(legacyDescPath, JSON.stringify(legacyDesc));
    writeFileSync(modernDescPath, JSON.stringify(modernDesc));
    writeFileSync(downDescPath, JSON.stringify(downDesc));

    const legacySock = join(root, 'legacy.sock');
    const modernSock = join(root, 'modern.sock');
    const downSock = join(root, 'down.sock');

    const legacyCounters = { envelopeRefusals: 0, handlerCalls: 0 };
    let modernHandlerCalls = 0;

    let legacyServer = bindUnixSocket({ path: legacySock, mode: 0o600 }, (unix) =>
      Bun.serve({
        unix,
        fetch: createLegacy041Ingress(
          legacyDesc,
          () => Response.json({ ok: true }),
          legacyCounters,
        ),
      }),
    );
    const modernIngress = createServiceIngress({
      descriptor: modernDesc,
      handler: () => {
        modernHandlerCalls += 1;
        return Response.json({ ok: true });
      },
    });
    const modernServer = bindUnixSocket({ path: modernSock, mode: 0o600 }, (unix) =>
      Bun.serve({ unix, fetch: (request) => modernIngress(request) }),
    );

    const nodeConfigPath = join(root, 'node.json');
    writeFileSync(
      nodeConfigPath,
      JSON.stringify({
        nodeId: 'preinstall-node',
        brokers: [
          {
            id: 'primary',
            url: 'http://127.0.0.1:1',
            token: 'preinstall-token'.padEnd(40, 'p'),
          },
        ],
        agentSocket: join(root, 'not-running-agent.sock'),
        services: {
          bindings: [
            {
              service: 'example.legacy',
              descriptorPath: legacyDescPath,
              socketPath: legacySock,
              endpointPath: '/invoke',
              maxInflight: 8,
              limits: UNARY_LIMITS,
            },
          ],
          grants: [],
          namespaces: ['example.'],
        },
      }),
      { mode: 0o600 },
    );
    writeFileSync(
      join(servicesDropDir, 'modern.json'),
      JSON.stringify({
        binding: {
          service: 'example.modern',
          descriptorPath: modernDescPath,
          socketPath: modernSock,
          endpointPath: '/invoke',
          maxInflight: 8,
          limits: UNARY_LIMITS,
        },
        callers: [],
      }),
    );
    const downDeclPath = join(servicesDropDir, 'down.json');
    writeFileSync(
      downDeclPath,
      JSON.stringify({
        binding: {
          service: 'example.down',
          descriptorPath: downDescPath,
          socketPath: downSock,
          endpointPath: '/invoke',
          maxInflight: 8,
          limits: UNARY_LIMITS,
        },
        callers: [],
      }),
    );

    try {
      // 1. With legacy + modern + missing socket: reports warn, ok, unknown (exit 3).
      const first = await runCli([
        'doctor',
        '--services',
        '--config',
        nodeConfigPath,
        '--json',
      ]);
      expect(first.code).toBe(3);
      const report1 = DoctorReportSchema.parse(JSON.parse(first.stdout));
      expect(report1.verdict).toBe('unknown');
      expect(report1.checks.find((c) => c.detail.includes('example.legacy'))?.level).toBe(
        'warn',
      );
      expect(report1.checks.find((c) => c.detail.includes('example.modern'))?.level).toBe(
        'ok',
      );
      expect(report1.checks.find((c) => c.detail.includes('example.down'))?.level).toBe(
        'unknown',
      );
      expect(legacyCounters.handlerCalls).toBe(0);
      expect(modernHandlerCalls).toBe(0);

      // 2. Remove missing socket -> legacy (warn) + modern (ok) => verdict warn (exit 1).
      rmSync(downDeclPath);
      const second = await runCli([
        'doctor',
        '--services',
        '--config',
        nodeConfigPath,
        '--json',
      ]);
      expect(second.code).toBe(1);
      const report2 = DoctorReportSchema.parse(JSON.parse(second.stdout));
      expect(report2.verdict).toBe('warn');
      expect(
        report2.checks.find((c) => c.detail.includes('example.legacy'))?.detail,
      ).toContain('rejects callerProcess');

      // 3. Upgrade legacy service to modern createServiceIngress -> verdict ok (exit 0).
      legacyServer.stop(true);
      rmSync(legacySock, { force: true });
      const upgradedLegacyIngress = createServiceIngress({
        descriptor: legacyDesc,
        handler: () => {
          legacyCounters.handlerCalls += 1;
          return Response.json({ ok: true });
        },
      });
      legacyServer = bindUnixSocket({ path: legacySock, mode: 0o600 }, (unix) =>
        Bun.serve({ unix, fetch: (request) => upgradedLegacyIngress(request) }),
      );
      const third = await runCli([
        'doctor',
        '--services',
        '--config',
        nodeConfigPath,
        '--json',
      ]);
      expect(third.code).toBe(0);
      const report3 = DoctorReportSchema.parse(JSON.parse(third.stdout));
      expect(report3.verdict).toBe('ok');
      expect(report3.checks.every((c) => c.level === 'ok')).toBe(true);
      expect(legacyCounters.handlerCalls).toBe(0);
      expect(modernHandlerCalls).toBe(0);
    } finally {
      legacyServer.stop(true);
      modernServer.stop(true);
      rmSync(root, { recursive: true, force: true });
    }
  });
});
