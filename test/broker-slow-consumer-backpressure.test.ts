import { afterEach, describe, expect, test } from 'bun:test';
import { randomBytes } from 'node:crypto';
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import {
  connect as connectTcp,
  createServer as createTcpServer,
  type Server as TcpServer,
  type Socket as TcpSocket,
} from 'node:net';
import { join } from 'node:path';
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import type { ServiceDescriptor } from '../packages/contracts/src/service/policy-schema.ts';
import { AuditRecordSchema } from '../packages/runtime/src/broker/audit-schema.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { brokerConfig, freePort } from './support.ts';

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<unknown> | unknown> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    try {
      await fn?.();
    } catch {
      // Best-effort test cleanup.
    }
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join('/tmp', prefix));
  tempDirs.push(dir);
  return dir;
}

async function waitFor(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 15_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(20);
  }
  throw new Error(`timed out waiting for: ${label}`);
}

async function startShapedTcpProxy(targetPort: number, rateBytesPerSec: number) {
  const sockets: Array<{ a: TcpSocket; b: TcpSocket }> = [];
  const state = {
    rateBytesPerSec,
    freezeDown: false,
    conns: 0,
  };
  const server: TcpServer = createTcpServer((a) => {
    state.conns += 1;
    const b = connectTcp(targetPort, '127.0.0.1');
    sockets.push({ a, b });
    const pipe = (from: TcpSocket, to: TcpSocket, isDown: boolean) => {
      let tail: Promise<void> = Promise.resolve();
      from.on('data', (chunk) => {
        if (isDown && state.freezeDown) {
          from.pause();
          return;
        }
        if (state.rateBytesPerSec > 0) from.pause();
        tail = tail.then(async () => {
          if (from.destroyed || to.destroyed || (isDown && state.freezeDown)) return;
          to.write(chunk);
          if (state.rateBytesPerSec > 0) {
            await Bun.sleep((Buffer.byteLength(chunk) / state.rateBytesPerSec) * 1_000);
            if (!from.destroyed && !(isDown && state.freezeDown)) from.resume();
          }
        });
      });
      from.on('close', () => {
        if (!to.destroyed) to.destroy();
      });
      from.on('error', () => {});
    };
    pipe(a, b, false);
    pipe(b, a, true);
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address();
  if (addr === null || typeof addr === 'string') throw new Error('proxy bind failed');
  cleanups.push(async () => {
    for (const pair of sockets) {
      pair.a.destroy();
      pair.b.destroy();
    }
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });
  return {
    state,
    port: addr.port,
    freezeDown(): void {
      state.freezeDown = true;
      for (const pair of sockets) pair.b.pause();
    },
  };
}

async function startLargeResponseService(dir: string, maxInflight: number) {
  const descriptor: ServiceDescriptor = {
    service: 'demo',
    revision: '1',
    maxInflight,
    operations: [
      {
        id: 'blob',
        effect: 'read',
        path: '/blob',
        limits: { timeoutMs: 30_000, requestBytes: 65_536, responseBytes: 1_048_576 },
        response: { kind: 'unary' },
      },
    ],
  };
  const descriptorPath = join(dir, 'demo.json');
  writeFileSync(descriptorPath, JSON.stringify(descriptor), { mode: 0o600 });
  const socketPath = join(dir, 'demo.sock');
  const BodySchema = z.looseObject({});
  const ingress = createServiceIngress({
    descriptor,
    handler: async (req) => {
      const body = BodySchema.parse(await req.json());
      const bytes = typeof body.bytes === 'number' ? body.bytes : 1_000_000;
      if (bytes <= 16) return Response.json({ ok: true });
      return Response.json({
        x: randomBytes(Math.floor(bytes * 0.74)).toString('base64'),
      });
    },
  });
  const server = Bun.serve({ unix: socketPath, fetch: ingress, idleTimeout: 0 });
  chmodSync(socketPath, 0o600);
  cleanups.push(() => server.stop(true));
  return {
    binding: {
      service: 'demo',
      descriptorPath,
      socketPath,
      endpointPath: '/_stitchwire/invoke',
      maxInflight,
      limits: { timeoutMs: 30_000, requestBytes: 65_536, responseBytes: 1_048_576 },
    },
  };
}

describe('broker WebSocket backpressure on slow links', () => {
  test('delivers all 32 concurrent 1 MiB responses over 20 MB/s and 4 MB/s links without silent drops', async () => {
    const dir = makeTempDir('sw-brk-bp-ok-');
    const svc = await startLargeResponseService(dir, 32);
    const brokerPort = await freePort();
    const tokens = { alpha: 'a'.repeat(40), beta: 'b'.repeat(40) };
    const grants = [
      {
        caller: 'alpha',
        target: 'beta',
        service: 'demo',
        scope: { kind: 'service-read' as const },
      },
    ];
    const broker = await startBroker(
      brokerConfig(tokens, {
        port: brokerPort,
        auditPath: join(dir, 'broker-audit.jsonl'),
        serviceGrants: grants,
      }),
    );
    cleanups.push(() => broker.stop());

    const proxy = await startShapedTcpProxy(brokerPort, 20 * 1024 * 1024);
    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'beta.sock'),
        brokers: [{ id: 'p', url: `http://127.0.0.1:${brokerPort}`, token: tokens.beta }],
        services: {
          bindings: [svc.binding],
          grants,
          namespaces: [],
          descriptors: [],
          dropInDir: null,
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta.stop());

    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'alpha.sock'),
        brokers: [
          { id: 'p', url: `http://127.0.0.1:${proxy.port}`, token: tokens.alpha },
        ],
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => alpha.stop());

    const client = createWireClient({ socketPath: join(dir, 'alpha.sock') });
    cleanups.push(() => client.close());
    await waitFor(async () => {
      const st = await client.status();
      return st.connected && st.nodes.some((n) => n.nodeId === 'beta' && n.online);
    }, 'both agents connected');

    for (const rate of [20 * 1024 * 1024, 4 * 1024 * 1024]) {
      proxy.state.rateBytesPerSec = rate;
      const results = await Promise.all(
        Array.from({ length: 32 }, () =>
          client.invokeService({
            to: 'beta',
            service: 'demo',
            revision: '1',
            operation: 'blob',
            payload: JSON.stringify({ bytes: 1_000_000 }),
            timeoutMs: 25_000,
          }),
        ),
      );
      expect(
        results.every(
          (r) => r.outcome.status === 'response' && r.outcome.httpStatus === 200,
        ),
      ).toBe(true);
    }
    expect(proxy.state.conns).toBe(1);
  });

  test('fails callers immediately and records websocket backpressure reason in broker audit when 64 MiB limit is exceeded', async () => {
    const dir = makeTempDir('sw-brk-bp-ovf-');
    const svc = await startLargeResponseService(dir, 100);
    const brokerPort = await freePort();
    const auditPath = join(dir, 'broker-audit.jsonl');
    const tokens = { alpha: 'a'.repeat(40), beta: 'b'.repeat(40) };
    const grants = [
      {
        caller: 'alpha',
        target: 'beta',
        service: 'demo',
        scope: { kind: 'service-read' as const },
      },
    ];
    const broker = await startBroker(
      brokerConfig(tokens, {
        port: brokerPort,
        auditPath,
        serviceGrants: grants,
        admission: {
          maxServiceCallsPerCaller: 100,
          maxServiceCallsTotal: 128,
        },
      }),
    );
    cleanups.push(() => broker.stop());

    const proxy = await startShapedTcpProxy(brokerPort, 0);
    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'beta.sock'),
        brokers: [{ id: 'p', url: `http://127.0.0.1:${brokerPort}`, token: tokens.beta }],
        services: {
          bindings: [svc.binding],
          grants,
          namespaces: [],
          descriptors: [],
          dropInDir: null,
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta.stop());

    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'alpha.sock'),
        brokers: [
          { id: 'p', url: `http://127.0.0.1:${proxy.port}`, token: tokens.alpha },
        ],
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => alpha.stop());

    const client = createWireClient({ socketPath: join(dir, 'alpha.sock') });
    const client2 = createWireClient({ socketPath: join(dir, 'alpha.sock') });
    cleanups.push(() => client.close());
    cleanups.push(() => client2.close());
    await waitFor(async () => {
      const st = await client.status();
      return st.connected && st.nodes.some((n) => n.nodeId === 'beta' && n.online);
    }, 'both agents connected for overflow test');

    // Warm up service descriptor before freezing the caller's downlink.
    const warm = await client.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'blob',
      payload: JSON.stringify({ bytes: 8 }),
      timeoutMs: 5_000,
    });
    expect(warm.outcome.status).toBe('response');

    // Throttle alpha's downlink to 500 KB/s so 100 x 1 MiB responses overflow the 64 MiB WebSocket
    // backpressureLimit immediately while keeping the TCP close/RST path observable.
    proxy.state.rateBytesPerSec = 500_000;

    const calls = Promise.all(
      Array.from({ length: 100 }, (_, i) =>
        (i < 50 ? client : client2)
          .invokeService({
            to: 'beta',
            service: 'demo',
            revision: '1',
            operation: 'blob',
            payload: JSON.stringify({ bytes: 1_040_000 }),
            timeoutMs: 25_000,
          })
          .catch((error: unknown) => ({
            outcome: {
              status: 'failure' as const,
              code:
                error !== null && typeof error === 'object' && 'code' in error
                  ? String(Reflect.get(error, 'code'))
                  : 'error',
            },
          })),
      ),
    );
    // Broker audit journal must record the exact disconnect reason.
    await waitFor(() => {
      try {
        const rows = readFileSync(auditPath, 'utf8')
          .trim()
          .split('\n')
          .filter(Boolean)
          .map((line) =>
            AuditRecordSchema.parse(Reflect.get(Object(JSON.parse(line)), 'event')),
          );
        return rows.some(
          (row) =>
            row.kind === 'disconnect' &&
            row.nodeId === 'alpha' &&
            row.reason === 'unsent limit reached',
        );
      } catch {
        return false;
      }
    }, 'broker audit recorded unsent limit reached');

    // The caller hears of the cut only behind the bytes the kernel already took for it. How many
    // those are depends on the machine, so the link is released once the broker has cut it.
    proxy.state.rateBytesPerSec = 0;
    const outcomes = await calls;

    // Callers fail immediately on broker disconnect (unavailable/unknown), NOT silent 25 s timeout.
    const failures = outcomes.filter((r) => r.outcome.status === 'failure');
    expect(failures.length).toBeGreaterThan(0);
    expect(
      failures.every(
        (r) => r.outcome.status === 'failure' && r.outcome.code !== 'timeout',
      ),
    ).toBe(true);
  });
});
