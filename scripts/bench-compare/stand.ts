import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import { createWireClient, type WireClient } from '../../packages/client/src/index.ts';
import { createServiceIngress } from '../../packages/local-client/src/ingress.ts';
import { buildBundle } from '../../packages/runtime/src/fleet/bundle.ts';
import { generateSigningKey } from '../../packages/runtime/src/fleet/signature.ts';
import { freePort, until } from '../../test/support.ts';
import { type ManagedProc, spawnWireChild, writeJsonAtomic } from './procs.ts';

const sha256 = (value: string): string =>
  createHash('sha256').update(value).digest('hex');

const BENCH_TOPICS = Array.from({ length: 8 }, (_, i) => `example.metrics.${i}`);

const STREAM_CHUNK = new Uint8Array(64 * 1024).fill(0x61);
const UNARY_REPLY_BODY = JSON.stringify({ data: 'x'.repeat(480) });
const BulkRequestSchema = z.object({ bytes: z.number().int().min(1) });

export interface BenchStand {
  readonly root: string;
  readonly brokerConfigs: readonly string[];
  readonly brokerAudits: readonly string[];
  readonly brokerProcs: readonly ManagedProc[];
  readonly targetConfigPath: string;
  readonly callerConfigPath: string;
  readonly targetProc: ManagedProc;
  readonly callerProc: ManagedProc;
  readonly callerClient: WireClient;
  readonly targetClient: WireClient;
  readonly descriptorPath: string;
  readonly ownerSocketPath: string;
  readonly tokens: { readonly caller: string; readonly target: string };
  readonly ports: readonly number[];
  stop(): Promise<void>;
}

/**
 * Starts an isolated local benchmark stand (1 or 2 brokers, `target` + `caller` agents, local
 * owner Unix service, and drop-in directories) using binaries/code exclusively from `treeRoot`.
 */
export async function startBenchStand(
  treeRoot: string,
  options: {
    readonly brokerCount?: 1 | 2;
    readonly grantExtra?: boolean;
    readonly includeDropIns?: boolean;
  } = {},
): Promise<BenchStand> {
  const brokerCount = options.brokerCount ?? 1;
  const grantExtra = options.grantExtra ?? false;
  const includeDropIns = options.includeDropIns ?? false;
  const root = mkdtempSync(join(tmpdir(), 'sw-bench-compare-'));
  const tokens = {
    caller: 'bench-caller-token'.padEnd(40, 'c'),
    target: 'bench-target-token'.padEnd(40, 't'),
  };
  const ports = Array.from({ length: brokerCount }, () => freePort());
  const ownerSocketPath = join(root, 'owner.sock');
  const descriptorPath = join(root, 'descriptor.json');

  const unaryLimits = { requestBytes: 16_384, responseBytes: 16_384, timeoutMs: 10_000 };
  const streamLimits = {
    requestBytes: 16_384,
    responseBytes: 256 * 1024 * 1024,
    timeoutMs: 10_000,
  };
  const descriptor = {
    service: 'example.bench',
    revision: 'r1',
    maxInflight: 32,
    operations: [
      {
        id: 'ping',
        path: '/ping',
        effect: 'read' as const,
        limits: unaryLimits,
        response: { kind: 'unary' as const },
      },
      {
        id: 'extra',
        path: '/extra',
        effect: 'write' as const,
        limits: unaryLimits,
        response: { kind: 'unary' as const },
      },
      {
        id: 'bulk',
        path: '/bulk',
        effect: 'read' as const,
        limits: streamLimits,
        response: { kind: 'stream' as const, lifetimeMs: 120_000, idleTimeoutMs: 0 },
      },
    ],
  };
  writeFileSync(descriptorPath, JSON.stringify(descriptor));

  const ingress = createServiceIngress({
    descriptor,
    handler: async (request) => {
      const url = new URL(request.url);
      if (url.pathname === '/bulk') {
        const parsed = BulkRequestSchema.parse(await request.json());
        let remaining = parsed.bytes;
        const body = new ReadableStream<Uint8Array>({
          pull(controller) {
            if (remaining <= 0) {
              controller.close();
              return;
            }
            const next = Math.min(remaining, STREAM_CHUNK.byteLength);
            remaining -= next;
            controller.enqueue(
              next === STREAM_CHUNK.byteLength
                ? STREAM_CHUNK
                : STREAM_CHUNK.subarray(0, next),
            );
          },
        });
        return new Response(body, {
          headers: { 'content-type': 'application/octet-stream' },
        });
      }
      return new Response(UNARY_REPLY_BODY, {
        headers: { 'content-type': 'application/json' },
      });
    },
  });
  const owner = bindUnixSocket({ path: ownerSocketPath, mode: 0o600 }, (unix) =>
    Bun.serve({ unix, fetch: (request) => ingress(request) }),
  );

  const serviceGrants = [
    {
      caller: 'caller',
      target: 'target',
      service: 'example.bench',
      scope: { kind: 'service-read' as const },
    },
    ...(grantExtra
      ? [
          {
            caller: 'caller',
            target: 'target',
            service: 'example.bench',
            scope: { kind: 'operation' as const, operation: 'extra' },
          },
        ]
      : []),
  ];

  const fleetTrust = includeDropIns
    ? (() => {
        const signer = generateSigningKey();
        const bundle = buildBundle({
          manifest: {
            version: 1,
            members: {
              caller: { copy: 'full', zone: 'inner' },
              target: { copy: 'full', zone: 'inner' },
            },
            access: [
              {
                from: 'caller',
                to: 'target',
                services: { 'example.bench': ['service-read'] },
              },
            ],
            topics: {},
            serviceNamespaces: { target: ['example.'] },
            topicNamespaces: {
              'example.': { producer: 'caller', subscribers: ['target'], maxTopics: 16 },
            },
          },
          serial: 1,
          issuedAt: '2026-01-01T00:00:00.000Z',
          keyId: 'bench',
          privateKeyPem: signer.privateKeyPem,
        });
        return { bundle, trust: [{ id: 'bench', publicKey: signer.publicKey }] };
      })()
    : null;

  const brokerConfigs: string[] = [];
  const brokerAudits: string[] = [];
  const brokerProcs: ManagedProc[] = [];

  for (let i = 0; i < brokerCount; i += 1) {
    const dir = join(root, `broker-${i}`);
    mkdirSync(dir, { recursive: true });
    const cfgPath = join(dir, 'broker.json');
    const auditPath = join(dir, 'audit.jsonl');
    const brokerBundlePath = join(dir, 'fleet-bundle.json');
    if (fleetTrust !== null) writeJsonAtomic(brokerBundlePath, fleetTrust.bundle);
    const cfg = {
      host: '127.0.0.1',
      port: ports[i],
      auditPath,
      ...(fleetTrust === null
        ? {}
        : { fleet: { copy: brokerBundlePath, trust: fleetTrust.trust } }),
      nodes: [
        { id: 'caller', tokenSha256s: [sha256(tokens.caller)], zone: 'inner' },
        { id: 'target', tokenSha256s: [sha256(tokens.target)], zone: 'inner' },
      ],
      capabilities: {
        caller: [
          { operation: 'publish', targets: ['*'] },
          { operation: 'subscribe', targets: ['*'] },
        ],
        target: [
          { operation: 'publish', targets: ['*'] },
          { operation: 'subscribe', targets: ['*'] },
        ],
      },
      topics: Object.fromEntries(
        BENCH_TOPICS.map((topic) => [
          topic,
          {
            producer: 'caller',
            subscribers: ['target'],
            delivery: 'ordered',
            maxEventsPerSecond: 10_000,
          },
        ]),
      ),
      serviceGrants,
      serviceNamespaces: { target: ['example.'] },
      topicNamespaces: {
        'example.': { producer: 'caller', subscribers: ['target'], maxTopics: 16 },
      },
      admission: {
        maxCallsPerMinutePerNode: 60_000,
        maxStreamOpensPerMinute: 60_000,
        maxStreamBytes: 256 * 1024 * 1024,
        maxServiceCallsTotal: 1_024,
        maxServiceCallsPerCaller: 512,
      },
    };
    writeJsonAtomic(cfgPath, cfg);
    brokerConfigs.push(cfgPath);
    brokerAudits.push(auditPath);
    brokerProcs.push(
      spawnWireChild(
        treeRoot,
        `broker-${i}`,
        ['broker', '--config', cfgPath],
        join(dir, 'metrics.jsonl'),
      ),
    );
  }

  const brokerEndpoints = (token: string) =>
    ports.map((port, i) => ({
      id: i === 0 ? 'primary' : `secondary-${i}`,
      url: `http://127.0.0.1:${port}`,
      token,
    }));

  const targetDir = join(root, 'target');
  const callerDir = join(root, 'caller');
  mkdirSync(targetDir, { recursive: true });
  mkdirSync(callerDir, { recursive: true });
  const targetBundlePath = join(targetDir, 'fleet-bundle.json');
  const callerBundlePath = join(callerDir, 'fleet-bundle.json');
  if (fleetTrust !== null) {
    writeJsonAtomic(targetBundlePath, fleetTrust.bundle);
    writeJsonAtomic(callerBundlePath, fleetTrust.bundle);
  }
  if (includeDropIns) {
    const servicesDropDir = join(targetDir, 'services.d');
    const eventsDropDir = join(callerDir, 'events.d');
    mkdirSync(servicesDropDir, { recursive: true });
    mkdirSync(eventsDropDir, { recursive: true });
    writeJsonAtomic(join(servicesDropDir, 'bench.json'), {
      binding: {
        service: 'example.bench',
        descriptorPath,
        socketPath: ownerSocketPath,
        endpointPath: '/invoke',
        maxInflight: 32,
        limits: unaryLimits,
        streamLimits: { responseBytes: 256 * 1024 * 1024, lifetimeMs: 120_000 },
      },
      callers: [{ caller: 'caller', scope: { kind: 'service-read' } }],
    });
    writeJsonAtomic(join(eventsDropDir, 'bench.json'), {
      topics: { 'example.metrics.idle': { delivery: 'ordered' } },
    });
  }
  const targetConfigPath = join(targetDir, 'node.json');
  const callerConfigPath = join(callerDir, 'node.json');
  const targetSock = join(targetDir, 'agent.sock');
  const callerSock = join(callerDir, 'agent.sock');

  writeJsonAtomic(targetConfigPath, {
    nodeId: 'target',
    brokers: brokerEndpoints(tokens.target),
    agentSocket: targetSock,
    ...(fleetTrust === null
      ? {}
      : { fleet: { copy: targetBundlePath, trust: fleetTrust.trust } }),
    events: { publish: [], subscribe: BENCH_TOPICS },
    services: {
      bindings: includeDropIns
        ? []
        : [
            {
              service: 'example.bench',
              descriptorPath,
              socketPath: ownerSocketPath,
              endpointPath: '/invoke',
              maxInflight: 32,
              limits: unaryLimits,
              streamLimits: { responseBytes: 256 * 1024 * 1024, lifetimeMs: 120_000 },
            },
          ],
      grants: includeDropIns ? [] : serviceGrants,
      namespaces: ['example.'],
    },
    admission: {
      maxPublishesPerMinute: 60_000,
      maxCallsPerMinute: 60_000,
    },
  });

  writeJsonAtomic(callerConfigPath, {
    nodeId: 'caller',
    brokers: brokerEndpoints(tokens.caller),
    agentSocket: callerSock,
    ...(fleetTrust === null
      ? {}
      : { fleet: { copy: callerBundlePath, trust: fleetTrust.trust } }),
    events: {
      publish: BENCH_TOPICS,
      subscribe: [],
      ...(includeDropIns ? { namespaces: { publish: ['example.'], subscribe: [] } } : {}),
    },
    admission: {
      maxPublishesPerMinute: 60_000,
      maxCallsPerMinute: 60_000,
    },
  });

  const targetProc = spawnWireChild(
    treeRoot,
    'target',
    ['agent', '--config', targetConfigPath],
    join(targetDir, 'metrics.jsonl'),
  );
  const callerProc = spawnWireChild(
    treeRoot,
    'caller',
    ['agent', '--config', callerConfigPath],
    join(callerDir, 'metrics.jsonl'),
  );

  const callerClient = createWireClient({ socketPath: callerSock });
  const targetClient = createWireClient({ socketPath: targetSock });

  const stop = async (): Promise<void> => {
    callerClient.close();
    targetClient.close();
    await Promise.all([
      callerProc.stop(),
      targetProc.stop(),
      ...brokerProcs.map((proc) => proc.stop()),
    ]);
    owner.stop(true);
    rmSync(root, { recursive: true, force: true });
  };

  try {
    const ready = await until(
      async () => {
        try {
          const [cs, ts] = await Promise.all([
            callerClient.status(),
            targetClient.status(),
          ]);
          const allCaller =
            cs.lanes.length === brokerCount && cs.lanes.every((l) => l.connected);
          const allTarget =
            ts.lanes.length === brokerCount && ts.lanes.every((l) => l.connected);
          const targetVisible = cs.nodes.some((n) => n.nodeId === 'target' && n.online);
          return allCaller && allTarget && targetVisible;
        } catch {
          return false;
        }
      },
      15_000,
      40,
    );
    if (!ready) {
      const diag = [...brokerProcs, targetProc, callerProc]
        .map(
          (p) =>
            `${p.role}(exit=${String(p.child.exitCode)}): ${p.stderrText() || '<empty>'}`,
        )
        .join('\n');
      throw new Error(`stand failed to connect for ${treeRoot}\n${diag}`);
    }
  } catch (error) {
    await stop();
    throw error;
  }

  return {
    root,
    brokerConfigs,
    brokerAudits,
    brokerProcs,
    targetConfigPath,
    callerConfigPath,
    targetProc,
    callerProc,
    callerClient,
    targetClient,
    descriptorPath,
    ownerSocketPath,
    tokens,
    ports,
    stop,
  };
}
