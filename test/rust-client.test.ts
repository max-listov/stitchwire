/**
 * End-to-end tests of the Rust `stitchwire-client` crate (`rust/`) against a real StitchWire
 * broker and two real node agents: status, publish, follow across an agent restart with `missed`
 * reporting, unary + streaming service calls in both directions, and owner-side `ServiceIngressServer`
 * drop-in declaration and exact 400 refusals.
 */

import { beforeAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import { ServiceDescriptorSchema } from '../packages/contracts/src/service/policy-schema.ts';
import { processEnv } from '../packages/local-client/src/env.ts';
import {
  createServiceIngress,
  serviceCaller,
} from '../packages/local-client/src/ingress.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { brokerConfig, freePort, until } from './support.ts';

const RUST_DIR = resolve(import.meta.dir, '../rust');
setDefaultTimeout(60_000);

function findCargo(): string | null {
  const fromPath = Bun.which('cargo');
  if (fromPath !== null) return fromPath;
  const homeCargo = join(homedir(), '.cargo', 'bin', 'cargo');
  return existsSync(homeCargo) ? homeCargo : null;
}

const cargoBin = findCargo();
const hasRust = cargoBin !== null;

type DriverLine = Record<string, unknown>;

function startRustDriver(binary: string, socketPath: string) {
  const child = Bun.spawn([binary, socketPath], {
    stdin: 'pipe',
    stdout: 'pipe',
    stderr: 'inherit',
  });
  const pending = new Map<number, (line: DriverLine) => void>();
  const followEvents: DriverLine[] = [];
  let nextId = 0;

  void (async () => {
    let rest = '';
    for await (const chunk of child.stdout.pipeThrough(new TextDecoderStream())) {
      const lines = (rest + chunk).split('\n');
      rest = lines.pop() ?? '';
      for (const raw of lines) {
        if (!raw.trim()) continue;
        const parsed = z.record(z.string(), z.unknown()).parse(JSON.parse(raw));
        if ('follow' in parsed) {
          followEvents.push(parsed);
        }
        if (typeof parsed.id === 'number') {
          const resolveFn = pending.get(parsed.id);
          if (resolveFn) {
            pending.delete(parsed.id);
            resolveFn(parsed);
          }
        }
      }
    }
  })();

  return {
    followEvents,
    ask(cmd: DriverLine): Promise<DriverLine> {
      nextId += 1;
      const id = nextId;
      const promise = new Promise<DriverLine>((resolveFn) => {
        pending.set(id, resolveFn);
      });
      child.stdin.write(`${JSON.stringify({ id, ...cmd })}\n`);
      child.stdin.flush();
      return promise;
    },
    async stop() {
      try {
        await Promise.race([this.ask({ do: 'quit' }), Bun.sleep(2_000)]);
      } finally {
        child.kill();
        await child.exited;
      }
    },
  };
}

async function rawUnixHttp(socketPath: string, requestText: string): Promise<string> {
  return await new Promise((resolveFn, rejectFn) => {
    let out = '';
    void Bun.connect({
      unix: socketPath,
      socket: {
        open(socket) {
          socket.write(requestText);
        },
        data(_socket, data) {
          out += new TextDecoder().decode(data);
        },
        close() {
          resolveFn(out);
        },
        error(_socket, err) {
          rejectFn(err);
        },
      },
    }).catch(rejectFn);
  });
}

describe.skipIf(!hasRust)(
  'the Rust stitchwire-client crate against a real broker and agents',
  () => {
    let driverBinary = '';

    beforeAll(async () => {
      if (!cargoBin) return;
      const cargoDir = join(homedir(), '.cargo', 'bin');
      const env = {
        ...processEnv,
        PATH: `${cargoDir}:${processEnv.PATH ?? '/usr/bin:/bin'}`,
      };
      const build = Bun.spawn(
        [cargoBin, 'build', '--locked', '--example', 'wire_driver'],
        {
          cwd: RUST_DIR,
          env,
          stdout: 'pipe',
          stderr: 'inherit',
        },
      );
      const out = await new Response(build.stdout).text();
      if ((await build.exited) !== 0) {
        throw new Error(`cargo build --example wire_driver failed:\n${out}`);
      }
      driverBinary = join(RUST_DIR, 'target', 'debug', 'examples', 'wire_driver');
      expect(existsSync(driverBinary)).toBe(true);
    }, 120_000);

    test('status, publish, follow across agent restart with missed detection, and bidirectional unary/streaming services', async () => {
      const dir = mkdtempSync(join(tmpdir(), 'sw-rust-e2e-'));
      const port = freePort();
      const tokens = {
        alpha: 'a'.repeat(40),
        bravo: 'b'.repeat(40),
      };
      const topicName = 'sample.rust.events';

      const tsServiceDescPath = join(dir, 'ts-svc-descriptor.json');
      const tsServiceSockPath = join(dir, 'ts-svc.sock');
      const tsServiceDescriptor = ServiceDescriptorSchema.parse({
        service: 'sample.ts',
        revision: '1',
        maxInflight: 8,
        operations: [
          {
            id: 'greet',
            path: '/greet',
            effect: 'read',
            limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5000 },
            response: { kind: 'unary' },
          },
          {
            id: 'count',
            path: '/count',
            effect: 'read',
            limits: { requestBytes: 1024, responseBytes: 65_536, timeoutMs: 5000 },
            response: { kind: 'stream', lifetimeMs: 10_000, idleTimeoutMs: 5_000 },
          },
        ],
      });
      writeFileSync(tsServiceDescPath, JSON.stringify(tsServiceDescriptor), {
        mode: 0o600,
      });

      const tsIngress = createServiceIngress({
        descriptor: tsServiceDescriptor,
        handler: async (req) => {
          const caller = serviceCaller({ req });
          const pathname = new URL(req.url).pathname;
          if (pathname === '/count') {
            const encoder = new TextEncoder();
            const stream = new ReadableStream<Uint8Array>({
              start(controller) {
                controller.enqueue(encoder.encode('{"n":1}\n'));
                controller.enqueue(encoder.encode('{"n":2}\n'));
                controller.close();
              },
            });
            return new Response(stream, {
              status: 200,
              headers: { 'content-type': 'application/x-ndjson' },
            });
          }
          const body = await req.json();
          return Response.json({
            fromTs: true,
            caller: caller?.caller ?? null,
            body,
          });
        },
      });
      const tsOwnerServer = await bindUnixSocket(
        { path: tsServiceSockPath, mode: 0o600 },
        (unix) => Bun.serve({ unix, fetch: (req) => tsIngress(req) }),
      );

      const broker = await startBroker(
        brokerConfig(tokens, {
          port,
          auditPath: join(dir, 'broker-audit.jsonl'),
          topics: {
            [topicName]: {
              producer: 'alpha',
              subscribers: ['bravo'],
              delivery: 'ordered',
            },
          },
          capabilities: {
            alpha: [
              { operation: 'publish', targets: ['alpha'] },
              { operation: 'stream', targets: ['bravo'] },
            ],
            bravo: [{ operation: 'subscribe', targets: ['alpha'] }],
          },
          serviceGrants: [
            {
              caller: 'alpha',
              target: 'bravo',
              service: 'sample.ts',
              scope: { kind: 'service-read' },
            },
          ],
          serviceNamespaces: { bravo: ['sample.'] },
        }),
      );

      const alphaSock = join(dir, 'alpha.sock');
      const bravoSock = join(dir, 'bravo.sock');
      const bravoDropInDir = join(dir, 'bravo-services.d');
      mkdirSync(bravoDropInDir, { recursive: true, mode: 0o700 });

      const alphaAgent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'alpha',
          serves: true,
          agentSocket: alphaSock,
          brokers: [
            { id: 'primary', url: `http://127.0.0.1:${port}`, token: tokens.alpha },
          ],
          events: { publish: [topicName] },
        }),
      );

      const bravoNodeConfig = () =>
        NodeConfigSchema.parse({
          nodeId: 'bravo',
          serves: true,
          agentSocket: bravoSock,
          brokers: [
            { id: 'primary', url: `http://127.0.0.1:${port}`, token: tokens.bravo },
          ],
          events: { subscribe: [topicName] },
          services: {
            namespaces: ['sample.'],
            dropInDir: bravoDropInDir,
            bindings: [
              {
                service: 'sample.ts',
                descriptorPath: tsServiceDescPath,
                socketPath: tsServiceSockPath,
                endpointPath: '/rpc',
                maxInflight: 8,
                limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5000 },
                streamLimits: { responseBytes: 65_536, lifetimeMs: 10_000 },
              },
            ],
            grants: [
              {
                caller: 'alpha',
                target: 'bravo',
                service: 'sample.ts',
                scope: { kind: 'service-read' },
              },
            ],
          },
        });

      let bravoAgent = await startAgent(bravoNodeConfig());
      const alphaTsClient = createWireClient({ socketPath: alphaSock });
      const alphaRust = startRustDriver(driverBinary, alphaSock);
      const bravoRust = startRustDriver(driverBinary, bravoSock);

      try {
        expect(
          await until(async () => {
            const a = await alphaRust.ask({ do: 'status' });
            const b = await bravoRust.ask({ do: 'status' });
            return a.connected === true && b.connected === true;
          }, 10_000),
        ).toBe(true);

        // 1) Status returns parsed fields AND raw JSON.
        const status = await bravoRust.ask({ do: 'status' });
        expect(status).toMatchObject({
          ok: true,
          nodeId: 'bravo',
          connected: true,
          v: 7,
          rawHasNodes: true,
        });

        // 2) Rust follower starts on bravo, receives seq 0 from Rust publisher on alpha.
        expect(
          await bravoRust.ask({ do: 'start_follow', topic: topicName }),
        ).toMatchObject({
          ok: true,
        });
        const sawReady = await until(
          () =>
            bravoRust.followEvents.some(
              (e) => e.follow === 'state' && e.state === 'ready',
            ),
          4_000,
        );
        if (!sawReady) {
          throw new Error(
            `follow never became ready; events=${JSON.stringify(bravoRust.followEvents)}`,
          );
        }

        const pub0 = await alphaRust.ask({
          do: 'publish',
          topic: topicName,
          data: '{"step":0}',
        });
        expect(pub0).toMatchObject({ ok: true, kind: 'accepted', seq: 0 });
        expect(
          await until(
            () => bravoRust.followEvents.some((e) => e.follow === 'event' && e.seq === 0),
            10_000,
          ),
        ).toBe(true);

        // 3) Restart bravo's agent while alpha publishes seq 1 & seq 2; then publish seq 3 after reconnect.
        // Rust follow must survive the restart, emit `waiting` -> `ready`, and report `missed` (after 0, next 3)!
        await bravoAgent.stop();
        expect(
          await until(
            () =>
              bravoRust.followEvents.some(
                (e) => e.follow === 'state' && e.state === 'waiting',
              ),
            10_000,
          ),
        ).toBe(true);

        expect(
          await alphaRust.ask({ do: 'publish', topic: topicName, data: '{"step":1}' }),
        ).toMatchObject({ ok: true, kind: 'accepted', seq: 1 });
        expect(
          await alphaRust.ask({ do: 'publish', topic: topicName, data: '{"step":2}' }),
        ).toMatchObject({ ok: true, kind: 'accepted', seq: 2 });

        const readyBefore = bravoRust.followEvents.filter(
          (e) => e.follow === 'state' && e.state === 'ready',
        ).length;
        bravoAgent = await startAgent(bravoNodeConfig());
        expect(
          await until(
            () =>
              bravoRust.followEvents.filter(
                (e) => e.follow === 'state' && e.state === 'ready',
              ).length > readyBefore,
            10_000,
          ),
        ).toBe(true);

        expect(
          await alphaRust.ask({ do: 'publish', topic: topicName, data: '{"step":3}' }),
        ).toMatchObject({ ok: true, kind: 'accepted', seq: 3 });

        expect(
          await until(
            () => bravoRust.followEvents.some((e) => e.follow === 'event' && e.seq === 3),
            10_000,
          ),
        ).toBe(true);
        const missed = bravoRust.followEvents.find((e) => e.follow === 'missed');
        expect(missed).toMatchObject({
          follow: 'missed',
          after: { seq: 0 },
          next: { seq: 3 },
        });

        // Immediate stop of quiet follow from another thread.
        const stopFollow = await bravoRust.ask({ do: 'stop_follow' });
        expect(stopFollow).toMatchObject({ ok: true });
        expect(Number(stopFollow.elapsedMs)).toBeLessThan(250);

        // 4) Rust client calls TypeScript service (unary + streaming).
        const unaryRes = await alphaRust.ask({
          do: 'invoke_service',
          to: 'bravo',
          service: 'sample.ts',
          revision: '1',
          operation: 'greet',
          payload: '{"who":"rust"}',
          timeoutMs: 5000,
        });
        expect(unaryRes).toMatchObject({ ok: true, status: 'response', httpStatus: 200 });
        expect(JSON.parse(String(unaryRes.payload))).toMatchObject({
          fromTs: true,
          caller: 'alpha',
          body: { who: 'rust' },
        });

        const streamRes = await alphaRust.ask({
          do: 'stream_service',
          to: 'bravo',
          service: 'sample.ts',
          revision: '1',
          operation: 'count',
          payload: '{}',
          timeoutMs: 5000,
        });
        expect(streamRes).toMatchObject({
          ok: true,
          terminal: { kind: 'end', reason: 'completed' },
        });
        expect(z.array(z.string()).parse(streamRes.chunks).join('')).toBe(
          '{"n":1}\n{"n":2}\n',
        );

        // 5) Rust ServiceIngressServer + drop-in declaration answers TypeScript caller through real broker!
        const rustSvcSock = join(dir, 'rust-svc.sock');
        const rustSvcDesc = join(dir, 'rust-svc-descriptor.json');
        expect(
          await bravoRust.ask({
            do: 'start_service',
            socketPath: rustSvcSock,
            descriptorPath: rustSvcDesc,
            dropInDir: bravoDropInDir,
            allowCaller: 'alpha',
          }),
        ).toMatchObject({ ok: true });

        // Wait until alpha can invoke the newly declared Rust service through the real broker.
        expect(
          await until(async () => {
            const out = await alphaTsClient.invokeService({
              to: 'bravo',
              service: 'sample.rust',
              revision: '1',
              operation: 'echo',
              payload: '{"hello":"rust"}',
              timeoutMs: 5000,
            });
            return out.outcome.status === 'response' && out.outcome.httpStatus === 200;
          }, 10_000),
        ).toBe(true);

        const rustEcho = await alphaTsClient.invokeService({
          to: 'bravo',
          service: 'sample.rust',
          revision: '1',
          operation: 'echo',
          payload: '{"hello":"rust"}',
          timeoutMs: 5000,
        });
        expect(rustEcho.outcome.status).toBe('response');
        if (rustEcho.outcome.status === 'response') {
          expect(rustEcho.outcome.httpStatus).toBe(200);
          expect(JSON.parse(rustEcho.outcome.payload)).toMatchObject({
            caller: 'alpha',
            operation: 'echo',
            path: '/echo',
            hasProcess: true,
            received: { hello: 'rust' },
          });
        }

        // Streaming call from TypeScript client to Rust ServiceIngressServer through real broker!
        const rustStreamFeed = alphaTsClient.stream({
          to: 'bravo',
          source: {
            kind: 'service',
            service: 'sample.rust',
            revision: '1',
            operation: 'ticks',
            payload: '{}',
          },
          timeoutMs: 5000,
        });
        let streamBody = '';
        let sawEnd = false;
        for await (const item of rustStreamFeed) {
          if (item.kind === 'chunk') streamBody += new TextDecoder().decode(item.data);
          if (item.kind === 'end') {
            expect(item.frame.reason).toBe('completed');
            sawEnd = true;
          }
        }
        expect(sawEnd).toBe(true);
        expect(streamBody).toContain('"tick":1');
        expect(streamBody).toContain('"tick":2');

        // Adversarial probes directly to the Rust ServiceIngressServer socket match TypeScript 400 refusals!
        const badServiceEnv = JSON.stringify({
          v: 1,
          id: '11111111-1111-4111-8111-111111111111',
          caller: 'alpha',
          service: 'foreign.svc',
          revision: '1',
          operation: 'echo',
          payload: '{}',
        });
        const foreignResp = await rawUnixHttp(
          rustSvcSock,
          `POST /rpc HTTP/1.1\r\nHost: owner.invalid\r\nContent-Type: application/json\r\nContent-Length: ${badServiceEnv.length}\r\n\r\n${badServiceEnv}`,
        );
        expect(foreignResp).toContain('HTTP/1.1 400');
        expect(foreignResp).toContain('"detail":"service is not served here"');

        const badOpEnv = JSON.stringify({
          v: 1,
          id: '11111111-1111-4111-8111-111111111111',
          caller: 'alpha',
          service: 'sample.rust',
          revision: '1',
          operation: 'missing.op',
          payload: '{}',
        });
        const badOpResp = await rawUnixHttp(
          rustSvcSock,
          `POST /rpc HTTP/1.1\r\nHost: owner.invalid\r\nContent-Type: application/json\r\nContent-Length: ${badOpEnv.length}\r\n\r\n${badOpEnv}`,
        );
        expect(badOpResp).toContain('HTTP/1.1 400');
        expect(badOpResp).toContain('"detail":"operation is not declared"');

        const bigPayloadEnv = JSON.stringify({
          v: 1,
          id: '11111111-1111-4111-8111-111111111111',
          caller: 'alpha',
          service: 'sample.rust',
          revision: '1',
          operation: 'echo',
          payload: JSON.stringify({ pad: 'x'.repeat(200) }),
        });
        const bigResp = await rawUnixHttp(
          rustSvcSock,
          `POST /rpc HTTP/1.1\r\nHost: owner.invalid\r\nContent-Type: application/json\r\nContent-Length: ${bigPayloadEnv.length}\r\n\r\n${bigPayloadEnv}`,
        );
        expect(bigResp).toContain('HTTP/1.1 400');
        expect(bigResp).toContain(
          '"detail":"payload exceeds the operation request limit"',
        );

        const stopSvc = await bravoRust.ask({ do: 'stop_service' });
        expect(stopSvc).toMatchObject({ ok: true });
        expect(Number(stopSvc.elapsedMs)).toBeLessThan(250);
      } finally {
        await alphaRust.stop();
        await bravoRust.stop();
        alphaTsClient.close();
        await bravoAgent.stop();
        await alphaAgent.stop();
        await broker.stop();
        tsOwnerServer.stop(true);
        rmSync(dir, { recursive: true, force: true });
      }
    });

    test('Rust ServiceIngressServer delivers HTTP 503 cleanly to Bun fetch even on 1 MiB concurrent POST bodies', async () => {
      const dir = mkdtempSync(join(tmpdir(), 'sw-rust-busy-'));
      const sock = join(dir, 'busy.sock');
      const proc = Bun.spawn([driverBinary, '--probe-busy', sock, '800'], {
        stdout: 'pipe',
        stderr: 'pipe',
      });
      try {
        const reader = proc.stdout.getReader();
        const first = await reader.read();
        reader.releaseLock();
        const readyText = new TextDecoder().decode(first.value ?? new Uint8Array());
        expect(readyText).toContain('READY');

        const call = async (padBytes: number): Promise<string> => {
          const body = JSON.stringify({
            v: 1,
            id: crypto.randomUUID(),
            caller: 'alpha',
            service: 'sample.busy',
            revision: '1',
            operation: 'state.read',
            payload: JSON.stringify('x'.repeat(padBytes)),
          });
          const res = await fetch('http://owner.invalid/wire', {
            unix: sock,
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body,
          });
          const text = await res.text();
          return `${res.status}:${text}`;
        };

        for (const size of [10, 300_000, 1_000_000]) {
          // Fill max_inflight = 2 with two held calls, then send 20 concurrent calls.
          const held = [call(10), call(10)];
          await Bun.sleep(150);
          const results = await Promise.all(Array.from({ length: 20 }, () => call(size)));
          for (const r of results) {
            expect(r.startsWith('503:')).toBe(true);
            expect(r).toContain('"error":"capacity"');
          }
          const heldRes = await Promise.all(held);
          for (const r of heldRes) {
            expect(r.startsWith('200:')).toBe(true);
          }
        }
      } finally {
        proc.kill();
        await proc.exited;
        rmSync(dir, { recursive: true, force: true });
      }
    });
  },
);
