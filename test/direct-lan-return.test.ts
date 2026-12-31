import { afterEach, describe, expect, test } from 'bun:test';
import { constants, randomBytes } from 'node:crypto';
import { EventEmitter } from 'node:events';
import {
  chmodSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import {
  connect as connectTcp,
  createServer as createTcpServer,
  type Server as TcpServer,
  type Socket as TcpSocket,
} from 'node:net';
import { join } from 'node:path';
import tls from 'node:tls';
import { createBoundedAdmission } from 'stitchkit/application';
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import { FleetManifestSchema } from '../packages/contracts/src/fleet/manifest.ts';
import {
  DirectStatusSchema,
  MAX_DIRECT_ENDPOINTS,
} from '../packages/contracts/src/protocol/direct.ts';
import type { ServiceDescriptor } from '../packages/contracts/src/service/policy-schema.ts';
import { createAudit } from '../packages/runtime/src/broker/audit.ts';
import { AuditRecordSchema } from '../packages/runtime/src/broker/audit-schema.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { DirectFramedSocket } from '../packages/runtime/src/direct/framing.ts';
import { loadOrCreateDirectIdentity } from '../packages/runtime/src/direct/identity.ts';
import { DirectManager } from '../packages/runtime/src/direct/manager.ts';
import type { LocalInterface } from '../packages/runtime/src/direct/network.ts';
import { buildBundle } from '../packages/runtime/src/fleet/bundle.ts';
import { generateSigningKey } from '../packages/runtime/src/fleet/signature.ts';
import { ExecutionAdmission } from '../packages/runtime/src/node/admission.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { FleetFollower } from '../packages/runtime/src/node/fleet-follower.ts';
import { createAgent } from '../packages/runtime/src/node/multi-home-agent.ts';
import { SshTargetManager } from '../packages/runtime/src/node/ssh-target.ts';
import { ServiceExecutor } from '../packages/runtime/src/service/executor.ts';
import { freePort } from './support.ts';

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<unknown> | unknown> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn !== undefined) {
      try {
        await fn();
      } catch {
        // Best-effort cleanup when a test already closed a handle explicitly.
      }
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
  check: () => boolean | Promise<boolean>,
  label: string,
  timeoutMs = 10_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(20);
  }
  throw new Error(`timed out waiting for: ${label}`);
}

async function startDelayBlackholeProxy(
  targetPort: number,
  options: { rateBytesPerSec?: number } = {},
) {
  const sockets: Array<{ a: TcpSocket; b: TcpSocket }> = [];
  const tails: Array<Promise<void>> = [];
  const state = {
    black: false,
    delayMs: 0,
    rateBytesPerSec: options.rateBytesPerSec ?? 0,
    conns: 0,
    upChunks: 0,
    downChunks: 0,
    sockets,
  };
  const server: TcpServer = createTcpServer((a) => {
    state.conns += 1;
    const b = connectTcp(targetPort, '127.0.0.1');
    state.sockets.push({ a, b });
    const pipe = (from: TcpSocket, to: TcpSocket, key: 'upChunks' | 'downChunks') => {
      let tail: Promise<void> = Promise.resolve();
      from.on('data', (chunk) => {
        state[key] += 1;
        const at = Date.now() + state.delayMs;
        if (state.rateBytesPerSec > 0) from.pause();
        tail = tail.then(async () => {
          const wait = at - Date.now();
          if (wait > 0) await Bun.sleep(wait);
          if (state.black || to.destroyed) return;
          if (state.rateBytesPerSec > 0) {
            // Pace smoothly in <= 16 KiB slices like a real MTU-paced link instead of 512 KiB bursts.
            const buf = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
            const sliceMax = 16 * 1024;
            for (let off = 0; off < buf.byteLength; off += sliceMax) {
              if (state.black || to.destroyed) return;
              const slice = buf.subarray(off, Math.min(buf.byteLength, off + sliceMax));
              to.write(slice);
              await Bun.sleep((slice.byteLength / state.rateBytesPerSec) * 1_000);
            }
            if (!from.destroyed) from.resume();
            return;
          }
          to.write(chunk);
        });
        tails.push(tail);
      });
      from.on('close', () => {
        if (!state.black) void tail.then(() => to.destroy());
      });
      from.on('error', () => {});
    };
    pipe(a, b, 'upChunks');
    pipe(b, a, 'downChunks');
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address();
  if (addr === null || typeof addr === 'string') throw new Error('proxy bind failed');
  cleanups.push(async () => {
    for (const pair of state.sockets) {
      pair.a.destroy();
      pair.b.destroy();
    }
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });
  return {
    ...state,
    get state() {
      return state;
    },
    port: addr.port,
    async waitIdle(): Promise<void> {
      while (tails.length > 0) {
        const batch = tails.splice(0, tails.length);
        await Promise.all(batch);
      }
    },
  };
}

async function startRawPeer(
  port: number,
  nodeId: string,
  identity: { cert: string; key: string },
  options: { sendHello?: boolean; serves?: boolean } = {},
) {
  const socket = tls.connect({
    host: '127.0.0.1',
    port,
    cert: identity.cert,
    key: identity.key,
    rejectUnauthorized: false,
    secureOptions: constants.SSL_OP_NO_TICKET,
  });
  await new Promise<void>((resolve, reject) => {
    socket.once('secureConnect', () => resolve());
    socket.once('error', reject);
  });
  const frames: Array<{ event: string; payload: unknown }> = [];
  let closed = false;
  let onFrameCallback: ((f: { event: string; payload: unknown }) => void) | undefined;
  socket.on('close', () => {
    closed = true;
  });
  socket.on('error', () => {});
  const framed = new DirectFramedSocket(socket, {
    onFrame: (f) => {
      frames.push(f);
      onFrameCallback?.(f);
    },
    onProtocolError: (detail) => {
      frames.push({ event: 'ERR', payload: detail });
    },
  });
  framed.markAuthenticated();
  cleanups.push(() => {
    framed.dispose();
    socket.destroy();
  });
  if (options.sendHello !== false) {
    framed.send('direct:hello', {
      protocolVersion: 2,
      nodeId,
      fleetSerial: null,
      serves: options.serves ?? true,
    });
    await waitFor(
      () => frames.some((f) => f.event === 'direct:hello') || closed,
      'raw peer hello',
    );
  }
  return {
    socket,
    framed,
    frames,
    get closed() {
      return closed;
    },
    set onFrame(fn: ((f: { event: string; payload: unknown }) => void) | undefined) {
      onFrameCallback = fn;
    },
  };
}

async function startDemoService(dir: string, service = 'demo') {
  const descriptor: ServiceDescriptor = {
    service,
    revision: '1',
    maxInflight: 32,
    operations: [
      {
        id: 'ping',
        effect: 'read',
        path: '/ping',
        limits: { timeoutMs: 30_000, requestBytes: 65_536, responseBytes: 1_048_576 },
        response: { kind: 'unary' },
      },
      {
        id: 'quiet',
        effect: 'read',
        path: '/quiet',
        limits: { timeoutMs: 10_000, requestBytes: 65_536, responseBytes: 65_536 },
        response: { kind: 'stream', lifetimeMs: 60_000, idleTimeoutMs: 30_000 },
      },
      {
        id: 'lines',
        effect: 'read',
        path: '/lines',
        limits: {
          timeoutMs: 20_000,
          requestBytes: 65_536,
          responseBytes: 16 * 1024 * 1024,
        },
        response: { kind: 'stream', lifetimeMs: 60_000, idleTimeoutMs: 30_000 },
      },
    ],
  };
  const descriptorPath = join(dir, 'demo.json');
  writeFileSync(descriptorPath, JSON.stringify(descriptor), { mode: 0o600 });
  const socketPath = join(dir, 'demo.sock');
  let pings = 0;
  const BodySchema = z.looseObject({});
  const ingress = createServiceIngress({
    descriptor,
    handler: async (req) => {
      const path = new URL(req.url).pathname;
      const body = BodySchema.parse(await req.json());
      if (path === '/ping') {
        if (typeof body.big === 'number' && body.big > 0) {
          const raw = randomBytes(Math.floor(body.big * 0.74)).toString('base64');
          return Response.json({ x: raw });
        }
        pings += 1;
        return Response.json({ n: pings });
      }
      if (path === '/quiet') {
        return new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(new TextEncoder().encode('first\n'));
            },
          }),
        );
      }
      const total = typeof body.n === 'number' ? body.n : 500;
      let i = 0;
      return new Response(
        new ReadableStream<Uint8Array>({
          async pull(controller) {
            if (i < total) {
              controller.enqueue(
                new TextEncoder().encode(
                  `${String(i).padStart(8, '0')} ${'x'.repeat(90)}\n`,
                ),
              );
              i += 1;
              await new Promise((r) => setImmediate(r));
            } else {
              controller.close();
            }
          },
        }),
      );
    },
  });
  const server = Bun.serve({ unix: socketPath, fetch: ingress, idleTimeout: 0 });
  chmodSync(socketPath, 0o600);
  cleanups.push(() => server.stop(true));
  return {
    get pings() {
      return pings;
    },
    binding: {
      service,
      descriptorPath,
      socketPath,
      endpointPath: '/_stitchwire/invoke',
      maxInflight: 32,
      limits: { timeoutMs: 30_000, requestBytes: 65_536, responseBytes: 1_048_576 },
      streamLimits: { lifetimeMs: 60_000, responseBytes: 16 * 1024 * 1024 },
    },
  };
}

function writePeersCache(path: string, entries: Readonly<Record<string, number>>): void {
  writeFileSync(
    path,
    JSON.stringify({
      version: 1,
      peers: Object.fromEntries(
        Object.entries(entries).map(([peer, port]) => [
          peer,
          {
            endpoints: [{ host: '127.0.0.1', port }],
            updatedAt: new Date().toISOString(),
          },
        ]),
      ),
    }),
    { mode: 0o600 },
  );
}

describe('Step 9 Part 1 return regressions (all 12 items)', () => {
  test('1: direct lane refuses device: true on both service:call and stream:open even when devices grant exists', async () => {
    const dir = makeTempDir('sw-r1-');
    const svc = await startDemoService(dir, 'demo.svc');
    const idGamma = loadOrCreateDirectIdentity(join(dir, 'g.crt'), join(dir, 'g.key'));
    const portB = await freePort();
    const dropInDir = join(dir, 'services.d');
    mkdirSync(dropInDir, { mode: 0o700 });
    const declPath = join(dropInDir, 'demo-svc.json');
    writeFileSync(
      declPath,
      JSON.stringify({
        binding: svc.binding,
        callers: [],
        devices: [{ kind: 'service-read' }],
      }),
      { mode: 0o600 },
    );

    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'beta.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        services: {
          bindings: [],
          grants: [],
          namespaces: ['demo.'],
          descriptors: [declPath],
          dropInDir: null,
        },
        direct: {
          enabled: true,
          port: portB,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'b.crt'),
          keyPath: join(dir, 'b.key'),
          peersCachePath: join(dir, 'b-peers.json'),
          peers: { gamma: { certSha256: idGamma.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta.stop());

    const rawGamma = await startRawPeer(portB, 'gamma', idGamma);
    const callId = crypto.randomUUID();
    rawGamma.framed.send('service:call', {
      id: callId,
      from: 'gamma',
      to: 'beta',
      service: 'demo.svc',
      revision: '1',
      operation: 'ping',
      payload: '{}',
      timeoutMs: 3_000,
      device: true,
    });
    await waitFor(
      () =>
        rawGamma.frames.some(
          (f) =>
            f.event === 'service:result' &&
            typeof f.payload === 'object' &&
            f.payload !== null &&
            Reflect.get(f.payload, 'id') === callId,
        ),
      'service:result for device:true',
    );
    const callReply = rawGamma.frames.find(
      (f) =>
        f.event === 'service:result' &&
        typeof f.payload === 'object' &&
        f.payload !== null &&
        Reflect.get(f.payload, 'id') === callId,
    );
    const CallReplySchema = z.object({
      outcome: z.object({ status: z.literal('failure'), code: z.literal('denied') }),
    });
    expect(CallReplySchema.safeParse(callReply?.payload).success).toBe(true);

    const streamId = crypto.randomUUID();
    rawGamma.framed.send('stream:open', {
      streamId,
      ts: new Date().toISOString(),
      from: 'gamma',
      to: 'beta',
      device: true,
      source: {
        kind: 'service',
        service: 'demo.svc',
        revision: '1',
        operation: 'quiet',
        payload: '{}',
      },
      timeoutMs: 3_000,
      requestedWindowBytes: 65_536,
    });
    await waitFor(
      () =>
        rawGamma.frames.some(
          (f) =>
            f.event === 'stream:open-ack' &&
            typeof f.payload === 'object' &&
            f.payload !== null &&
            Reflect.get(f.payload, 'streamId') === streamId,
        ),
      'stream:open-ack for device:true',
    );
    const streamAck = rawGamma.frames.find(
      (f) =>
        f.event === 'stream:open-ack' &&
        typeof f.payload === 'object' &&
        f.payload !== null &&
        Reflect.get(f.payload, 'streamId') === streamId,
    );
    const StreamAckSchema = z.object({
      admission: z.object({ accepted: z.literal(false), refusal: z.literal('policy') }),
    });
    expect(StreamAckSchema.safeParse(streamAck?.payload).success).toBe(true);
    expect(svc.pings).toBe(0);
  });

  test('2: FleetFollower.bundleForPeer uses reduceBundle so copy:own peer receives only its own slice', () => {
    const dir = makeTempDir('sw-r2-');
    const key = generateSigningKey();
    const idAlpha = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idBeta = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const idGamma = loadOrCreateDirectIdentity(join(dir, 'g.crt'), join(dir, 'g.key'));
    const manifest = FleetManifestSchema.parse({
      version: 1,
      members: {
        alpha: { zone: 'inner', copy: 'full', directCertSha256: idAlpha.certSha256 },
        beta: { zone: 'inner', copy: 'own', directCertSha256: idBeta.certSha256 },
        gamma: { zone: 'inner', copy: 'own', directCertSha256: idGamma.certSha256 },
      },
      access: [{ from: 'alpha', to: 'beta', services: { demo: ['service-read'] } }],
    });
    const bundle = buildBundle({
      manifest,
      serial: 3,
      issuedAt: '2026-12-30T12:00:00.000Z',
      keyId: 'k1',
      privateKeyPem: key.privateKeyPem,
    });
    const copyPath = join(dir, 'alpha-bundle.json');
    const cfg = NodeConfigSchema.parse({
      nodeId: 'alpha',
      agentSocket: join(dir, 'a.sock'),
      brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
      fleet: { trust: [{ id: 'k1', publicKey: key.publicKey }], copy: copyPath },
    });
    const follower = new FleetFollower('alpha', cfg.fleet, cfg, undefined, undefined);
    expect(follower.adoptPeerBundle(bundle, 'alpha')).toBe(true);

    const forOwnBeta = follower.bundleForPeer('beta');
    expect(forOwnBeta).not.toBeNull();
    expect(forOwnBeta?.full).toBeNull();
    expect(Object.keys(forOwnBeta?.slices ?? {})).toEqual(['beta']);

    const forFullAlpha = follower.bundleForPeer('alpha');
    expect(forFullAlpha?.full).not.toBeNull();

    expect(follower.bundleForPeer('outsider')).toBeNull();
  });

  test('3: replacing a half-dead connection aborts in-flight stream on the old connection cleanly', async () => {
    const dir = makeTempDir('sw-r3-');
    const idZeta = loadOrCreateDirectIdentity(join(dir, 'z.crt'), join(dir, 'z.key'));
    const idBeta = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const portZ = await freePort();

    const zeta = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'zeta',
        agentSocket: join(dir, 'z.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        direct: {
          enabled: true,
          port: portZ,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'z.crt'),
          keyPath: join(dir, 'z.key'),
          peersCachePath: join(dir, 'z-peers.json'),
          peers: { beta: { certSha256: idBeta.certSha256 } },
        },
      }),
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      {
        directTiming: {
          activeHeartbeatIntervalMs: 120,
          activeSilenceTimeoutMs: 450,
          idleProbeAfterMs: 150,
          preDispatchProbeTimeoutMs: 100,
        },
      },
    );
    cleanups.push(() => zeta.stop());
    void idZeta;

    const one = await startRawPeer(portZ, 'beta', idBeta);
    one.onFrame = (f) => {
      if (
        f.event === 'stream:open' &&
        typeof f.payload === 'object' &&
        f.payload !== null
      ) {
        const streamId = Reflect.get(f.payload, 'streamId');
        one.framed.send('stream:open-ack', {
          streamId,
          admission: {
            accepted: true,
            failure: 'none',
            refusal: 'none',
            retryAfterMs: null,
            transportCause: null,
            detail: '',
            limits: {
              maxChunkBytes: 32_768,
              maxWindowBytes: 1_048_576,
              maxStreamBytes: 1 << 30,
              slowConsumerTimeoutMs: 30_000,
            },
          },
        });
      }
    };

    await waitFor(
      async () =>
        (await zeta.status()).direct?.peers.some(
          (p) => p.nodeId === 'beta' && p.state === 'ready',
        ) === true,
      'zeta ready to beta one',
    );

    const streamEndRef: { detail: string | null } = { detail: null };
    const streamTask = (async () => {
      for await (const ev of zeta.openStream({
        to: 'beta',
        source: {
          kind: 'service',
          service: 'demo',
          revision: '1',
          operation: 'quiet',
          payload: '{}',
        },
        timeoutMs: 15_000,
      })) {
        if ('failure' in ev) {
          streamEndRef.detail = ev.detail;
          break;
        }
      }
    })();

    await waitFor(
      () => one.frames.some((f) => f.event === 'stream:window'),
      'stream window arrived on one',
    );

    // Freeze `one` silently without FIN/RST, then connect replacement `two`.
    one.socket.pause();
    one.onFrame = undefined;
    const two = await startRawPeer(portZ, 'beta', idBeta);
    two.onFrame = (f) => {
      if (f.event === 'direct:ping') two.framed.send('direct:pong', f.payload);
    };

    await waitFor(
      () => streamEndRef.detail !== null,
      'replaced connection stream aborted',
      3_000,
    );
    await streamTask;
    expect(streamEndRef.detail).toContain('direct lane closed');
    expect(two.closed).toBe(false);
  });

  test('4: returning non-canonical peer replaces a silently dead canonical connection via liveness probe', async () => {
    const dir = makeTempDir('sw-r4-');
    const svc = await startDemoService(dir);
    const idAlpha = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idBeta = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const portA = await freePort();
    const portB1 = await freePort();
    const proxy1 = await startDelayBlackholeProxy(portB1);

    const beta1 = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'b1.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        direct: {
          enabled: true,
          port: portB1,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'b.crt'),
          keyPath: join(dir, 'b.key'),
          peersCachePath: join(dir, 'b1-peers.json'),
          peers: { alpha: { certSha256: idAlpha.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta1.stop());

    const cacheA = join(dir, 'a-peers.json');
    writePeersCache(cacheA, { beta: proxy1.port });
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        services: {
          bindings: [svc.binding],
          grants: [
            {
              caller: 'beta',
              target: 'alpha',
              service: 'demo',
              scope: { kind: 'service-read' },
            },
          ],
          namespaces: [],
          descriptors: [],
          dropInDir: null,
        },
        direct: {
          enabled: true,
          port: portA,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA,
          peers: { beta: { certSha256: idBeta.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => alpha.stop());
    const clientA = createWireClient({ socketPath: join(dir, 'a.sock') });
    cleanups.push(() => clientA.close());
    await waitFor(
      async () =>
        (await clientA.status()).direct?.peers.some(
          (p) => p.nodeId === 'beta' && p.state === 'ready',
        ) === true,
      'alpha connected to beta1 through proxy1',
    );

    // Blackhole old canonical socket and stop beta1; beta2 comes back and dials alpha.
    proxy1.state.black = true;
    await beta1.stop();
    const cacheB2 = join(dir, 'b2-peers.json');
    writePeersCache(cacheB2, { alpha: portA });
    const beta2 = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'b2.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        direct: {
          enabled: true,
          port: await freePort(),
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'b.crt'),
          keyPath: join(dir, 'b.key'),
          peersCachePath: cacheB2,
          peers: { alpha: { certSha256: idAlpha.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta2.stop());
    const clientB2 = createWireClient({ socketPath: join(dir, 'b2.sock') });
    cleanups.push(() => clientB2.close());

    await waitFor(
      async () => {
        try {
          const res = await clientB2.invokeService({
            to: 'alpha',
            service: 'demo',
            revision: '1',
            operation: 'ping',
            payload: '{}',
            timeoutMs: 1_000,
          });
          return res.outcome.status === 'response' && res.outcome.httpStatus === 200;
        } catch {
          return false;
        }
      },
      'returning beta2 succeeded on alpha after dead canonical socket probe',
      6_000,
    );
  });

  test('5 & 6: stream:end never overtakes chunks, high queue stays independent of bulk, high overflow fails connection, and stalled line stream completes intact', async () => {
    class FakeTlsSocket extends EventEmitter {
      destroyed = false;
      writable = true;
      full = true;
      out: Buffer[] = [];
      write(b: Uint8Array) {
        this.out.push(Buffer.from(b));
        return !this.full;
      }
    }
    const fake = new FakeTlsSocket();
    const protoErrRef: { detail: string | null } = { detail: null };
    const framed = new DirectFramedSocket(fake, {
      onFrame() {},
      onProtocolError(detail) {
        protoErrRef.detail = detail;
      },
    });
    for (let i = 0; i < 4; i += 1) {
      expect(framed.send('stream:chunk', { seq: i, data: new Uint8Array(4) })).toBe(true);
    }
    // Even if a caller passes 'high' for stream:end, it stays ordered behind buffered chunks.
    expect(framed.send('stream:end', { lastSeq: 3 }, 'high')).toBe(true);
    fake.full = false;
    fake.emit('drain');
    const order = fake.out.map(
      (buf) => /stream:(chunk|end)/.exec(buf.toString('latin1'))?.[1],
    );
    expect(order).toEqual(['chunk', 'chunk', 'chunk', 'chunk', 'end']);

    // Stalled bulk queue does NOT block high-priority service:result frames.
    fake.full = true;
    let bulkTaken = 0;
    for (let i = 0; i < 1_000; i += 1) {
      if (framed.send('stream:chunk', { seq: i, data: new Uint8Array(64) }))
        bulkTaken += 1;
    }
    expect(bulkTaken).toBeLessThan(1_000);
    expect(framed.send('service:result', { id: 'ok-1' }, 'high')).toBe(true);

    // Overflowing the high control queue closes the connection honestly via onProtocolError.
    for (let i = 0; i < 5_000 && protoErrRef.detail === null; i += 1) {
      framed.send('service:result', { id: `h-${i}` }, 'high');
    }
    expect(protoErrRef.detail).toContain('control outbound queue overflow');
    framed.dispose();

    // Live small-line stream over a paused TCP proxy completes with 100% of bytes.
    const dir = makeTempDir('sw-r5-');
    const svc = await startDemoService(dir);
    const idA = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idB = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const portB = await freePort();
    const proxy = await startDelayBlackholeProxy(portB);

    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'b.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        services: {
          bindings: [svc.binding],
          grants: [
            {
              caller: 'alpha',
              target: 'beta',
              service: 'demo',
              scope: { kind: 'service-read' },
            },
          ],
          namespaces: [],
          descriptors: [],
          dropInDir: null,
        },
        direct: {
          enabled: true,
          port: portB,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'b.crt'),
          keyPath: join(dir, 'b.key'),
          peersCachePath: join(dir, 'b-peers.json'),
          peers: { alpha: { certSha256: idA.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta.stop());

    const cacheA = join(dir, 'a-peers.json');
    writePeersCache(cacheA, { beta: proxy.port });
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA,
          peers: { beta: { certSha256: idB.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => alpha.stop());
    const clientA = createWireClient({ socketPath: join(dir, 'a.sock') });
    cleanups.push(() => clientA.close());
    await waitFor(
      async () =>
        (await clientA.status()).direct?.peers.some(
          (p) => p.nodeId === 'beta' && p.state === 'ready',
        ) === true,
      'alpha ready for stalled line stream',
    );

    const streamPromise = (async () => {
      let bytes = 0;
      let reason = '';
      for await (const ev of clientA.stream({
        to: 'beta',
        source: {
          kind: 'service',
          service: 'demo',
          revision: '1',
          operation: 'lines',
          payload: JSON.stringify({ n: 1_500 }),
        },
        timeoutMs: 20_000,
      })) {
        if (ev.kind === 'chunk') bytes += ev.data.byteLength;
        else if (ev.kind === 'end') reason = ev.frame.reason;
        else reason = `error:${ev.frame.detail}`;
      }
      return { bytes, reason };
    })();

    await Bun.sleep(40);
    for (const pair of proxy.state.sockets) pair.b.pause();
    await Bun.sleep(400);
    for (const pair of proxy.state.sockets) pair.b.resume();

    const result = await streamPromise;
    expect(result).toEqual({ bytes: 150_000, reason: 'completed' });
  });

  test('7 & 8: slow pre-dispatch probe never kills an active stream, and cancelled stream returns connection to silent idle', async () => {
    const dir = makeTempDir('sw-r78-');
    const svc = await startDemoService(dir);
    const idA = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idB = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const portB = await freePort();
    const proxy = await startDelayBlackholeProxy(portB);

    const beta = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'b.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        services: {
          bindings: [svc.binding],
          grants: [
            {
              caller: 'alpha',
              target: 'beta',
              service: 'demo',
              scope: { kind: 'service-read' },
            },
          ],
          namespaces: [],
          descriptors: [],
          dropInDir: null,
        },
        direct: {
          enabled: true,
          port: portB,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'b.crt'),
          keyPath: join(dir, 'b.key'),
          peersCachePath: join(dir, 'b-peers.json'),
          peers: { alpha: { certSha256: idA.certSha256 } },
        },
      }),
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      {
        directTiming: {
          idleProbeAfterMs: 200,
          preDispatchProbeTimeoutMs: 100,
          activeHeartbeatIntervalMs: 300,
          activeSilenceTimeoutMs: 3_000,
        },
      },
    );
    cleanups.push(() => beta.stop());

    const cacheA = join(dir, 'a-peers.json');
    writePeersCache(cacheA, { beta: proxy.port });
    const alpha = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA,
          peers: { beta: { certSha256: idB.certSha256 } },
        },
      }),
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      {
        directTiming: {
          idleProbeAfterMs: 200,
          preDispatchProbeTimeoutMs: 100,
          activeHeartbeatIntervalMs: 300,
          activeSilenceTimeoutMs: 3_000,
        },
      },
    );
    cleanups.push(() => alpha.stop());
    await waitFor(
      async () =>
        (await alpha.status()).direct?.peers.some(
          (p) => p.nodeId === 'beta' && p.state === 'ready',
        ) === true,
      'alpha ready for items 7 & 8',
    );

    // Item 7: open quiet stream, add 160ms one-way delay (320ms RTT > 100ms pre-dispatch probe).
    const stream = alpha.openStream({
      to: 'beta',
      source: {
        kind: 'service',
        service: 'demo',
        revision: '1',
        operation: 'quiet',
        payload: '{}',
      },
      timeoutMs: 15_000,
    });
    const first = await stream.next();
    expect(first.done).toBe(false);
    expect(first.value !== undefined && !('error' in first.value)).toBe(true);

    proxy.state.delayMs = 160;
    const connsBefore = proxy.state.conns;
    await Bun.sleep(250);
    // Unary call hits slow pre-dispatch probe (>100ms) -> falls back to broker (dead port), but NEVER closes the direct socket!
    await alpha.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: '{}',
      timeoutMs: 400,
    });
    expect(proxy.state.conns).toBe(connsBefore);
    expect(
      (await alpha.status()).direct?.peers.some(
        (p) => p.nodeId === 'beta' && p.state === 'ready',
      ),
    ).toBe(true);

    // Item 8: cancel the stream and verify zero idle heartbeats afterwards.
    proxy.state.delayMs = 0;
    await stream.return?.(undefined);
    await Bun.sleep(250);
    const packetsBefore = proxy.state.upChunks + proxy.state.downChunks;
    await Bun.sleep(700);
    expect(proxy.state.upChunks + proxy.state.downChunks - packetsBefore).toBe(0);
  });

  test('9: rejected pre-hello dial backs off exponentially instead of polling every 2s', async () => {
    const dir = makeTempDir('sw-r9-');
    const idA = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idB = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const idWrong = loadOrCreateDirectIdentity(join(dir, 'x.crt'), join(dir, 'x.key'));
    const portB = await freePort();
    const proxy = await startDelayBlackholeProxy(portB);

    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'b.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        direct: {
          enabled: true,
          port: portB,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'b.crt'),
          keyPath: join(dir, 'b.key'),
          peersCachePath: join(dir, 'b-peers.json'),
          // Beta expects wrong cert for alpha, so TLS completes then beta destroys socket pre-hello.
          peers: { alpha: { certSha256: idWrong.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta.stop());
    void idA;

    const cacheA = join(dir, 'a-peers.json');
    writePeersCache(cacheA, { beta: proxy.port });
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA,
          peers: { beta: { certSha256: idB.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => alpha.stop());
    // Wait 3.6s: exponential backoff (0s, +1s, +2s -> next at +4s = 7s) allows at most 3 dials.
    await Bun.sleep(3_600);
    expect(proxy.state.conns).toBeGreaterThanOrEqual(2);
    expect(proxy.state.conns).toBeLessThanOrEqual(3);
  });

  test('10: dynamic interface changes open/close listeners, >8 endpoints stay capped in status, and own endpoint is never dialed', async () => {
    const dir = makeTempDir('sw-r10-');
    const idPeer = loadOrCreateDirectIdentity(join(dir, 'p.crt'), join(dir, 'p.key'));
    let currentIfaces: LocalInterface[] = [];
    const announced: Array<readonly { host: string; port: number }[]> = [];

    const cfg = NodeConfigSchema.parse({
      nodeId: 'alpha',
      agentSocket: join(dir, 'a.sock'),
      brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
      direct: {
        enabled: true,
        port: 0,
        bind: 'lan',
        allowLoopback: true,
        certPath: join(dir, 'a.crt'),
        keyPath: join(dir, 'a.key'),
        peersCachePath: join(dir, 'a-peers.json'),
        peers: { beta: { certSha256: idPeer.certSha256 } },
      },
    });
    const serviceExecutor = new ServiceExecutor(cfg.services, cfg.nodeId);
    const manager = new DirectManager({
      getConfig: () => cfg,
      serviceExecutor,
      streamAdmission: new ExecutionAdmission({
        maxInflight: cfg.admission.maxStreamProducers,
      }),
      streamConsumerSlots: createBoundedAdmission({
        policy: { global: { maxConcurrent: 4 } },
      }),
      sshTargets: new SshTargetManager(cfg),
      fleet: {
        currentSerial: () => null,
        bundleForPeer: () => null,
        adoptPeerBundle: () => false,
      },
      onAvailabilityChange: () => {},
      onEndpointsChanged: (eps) => announced.push([...eps]),
      getInterfaces: () => currentIfaces,
      lanInterfaceWatchMs: 0,
    });
    cleanups.push(() => manager.stop());

    // 1. Start with allowLoopback=true and 10 synthetic private LAN IPs (>8): bind fails cleanly on
    // unowned IPs and falls back cleanly, AND status validates strictly against DirectStatusSchema.
    currentIfaces = Array.from({ length: 10 }, (_, i) => ({
      address: `10.254.0.${i + 1}`,
      family: 'IPv4' as const,
      netmask: '255.255.255.0',
      internal: false,
    }));
    await manager.start();
    expect(manager.listeningEndpoints.length).toBeLessThanOrEqual(MAX_DIRECT_ENDPOINTS);
    expect(DirectStatusSchema.safeParse(manager.status()).success).toBe(true);

    // 2. Network becomes loopback-only (`[]` -> falls back to `127.0.0.1` since allowLoopback=true):
    // refreshNetwork() opens the listener dynamically and notifies broker callback!
    currentIfaces = [];
    await manager.refreshNetwork();
    expect(manager.listeningEndpoints).toHaveLength(1);
    const ownEp = manager.listeningEndpoints[0];
    expect(ownEp?.host).toBe('127.0.0.1');
    expect(announced.at(-1)).toEqual(manager.listeningEndpoints);

    // 3. Ingesting our own listening endpoint as a peer hint must NOT self-dial.
    if (ownEp !== undefined) {
      manager.ingestPeerHints({ beta: [ownEp] });
      await Bun.sleep(100);
      expect(manager.status().peers[0]?.lastError).toBe(
        'no hinted endpoint in local interface subnet',
      );
    }
  });

  test('11 & 12: SSH audit records real bytes, peerFleetSerial updates after bundle sync, and pin revocation mid-handshake closes immediately', async () => {
    const dir = makeTempDir('sw-r1112-');
    const idA = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idB = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const key = generateSigningKey();
    const manifest = FleetManifestSchema.parse({
      version: 1,
      members: {
        alpha: { zone: 'inner', copy: 'full', directCertSha256: idA.certSha256 },
        beta: { zone: 'inner', copy: 'full', directCertSha256: idB.certSha256 },
      },
      access: [{ from: 'alpha', to: 'beta', ssh: true }],
    });
    const bundleV2 = buildBundle({
      manifest,
      serial: 2,
      issuedAt: '2026-12-30T12:00:00.000Z',
      keyId: 'k1',
      privateKeyPem: key.privateKeyPem,
    });
    const bundlePathA = join(dir, 'bundle-a.json');
    writeFileSync(bundlePathA, JSON.stringify(bundleV2), { mode: 0o600 });

    const sshSockets = new Set<TcpSocket>();
    const fakeSshd = createTcpServer((sock) => {
      sshSockets.add(sock);
      sock.on('close', () => sshSockets.delete(sock));
      sock.on('error', () => {});
      sock.write('SSH-2.0-ByteCountSshd\r\n');
      sock.on('data', (chunk) => {
        if (!sock.destroyed)
          sock.write(Buffer.concat([Buffer.from('echo:'), Buffer.from(chunk)]));
      });
    });
    await new Promise<void>((resolve) => fakeSshd.listen(0, '127.0.0.1', resolve));
    const sshdAddr = fakeSshd.address();
    if (sshdAddr === null || typeof sshdAddr === 'string') throw new Error('sshd bind');
    cleanups.push(async () => {
      for (const s of sshSockets) s.destroy();
      await new Promise<void>((resolve) => fakeSshd.close(() => resolve()));
    });

    const portB = await freePort();
    const auditPathB = join(dir, 'beta-audit.jsonl');
    const auditB = await createAudit(auditPathB);
    cleanups.push(() => auditB.close());

    const cfgB = NodeConfigSchema.parse({
      nodeId: 'beta',
      agentSocket: join(dir, 'b.sock'),
      brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
      fleet: {
        trust: [{ id: 'k1', publicKey: key.publicKey }],
        copy: join(dir, 'bundle-b.json'),
      },
      ssh: { enabled: true, port: sshdAddr.port, allowCallers: ['alpha'] },
      direct: {
        enabled: true,
        port: portB,
        bind: ['127.0.0.1'],
        allowLoopback: true,
        certPath: join(dir, 'b.crt'),
        keyPath: join(dir, 'b.key'),
        peersCachePath: join(dir, 'b-peers.json'),
        peers: { alpha: { certSha256: idA.certSha256 } },
        sshCallers: ['alpha'],
      },
    });
    const beta = createAgent(
      cfgB,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      {
        directAudit: auditB,
      },
    );
    cleanups.push(() => beta.stop());

    const cacheA = join(dir, 'a-peers.json');
    writePeersCache(cacheA, { beta: portB });
    const alpha = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        fleet: { trust: [{ id: 'k1', publicKey: key.publicKey }], copy: bundlePathA },
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA,
          peers: { beta: { certSha256: idB.certSha256 } },
        },
      }),
    );
    cleanups.push(() => alpha.stop());

    // Item 11a: alpha pushes serial 2 to beta -> BOTH alpha and beta status reflect fleetSerial = 2!
    await waitFor(async () => {
      const stA = await alpha.status();
      const stB = await beta.status();
      return (
        stA.direct?.peers.some((p) => p.nodeId === 'beta' && p.fleetSerial === 2) ===
          true &&
        stB.direct?.peers.some((p) => p.nodeId === 'alpha' && p.fleetSerial === 2) ===
          true
      );
    }, 'both peers updated fleetSerial to 2 after bundle sync');

    // Item 11b: SSH traffic over direct lane records real non-zero callerToTargetBytes and targetToCallerBytes!
    const received: Buffer[] = [];
    let sshClosed = false;
    const sshOpen = await alpha.openSsh(
      { to: 'beta' },
      {
        onData: (chunk) => received.push(Buffer.from(chunk)),
        onDrain: () => {},
        onHalfClose: () => {},
        onClose: () => {
          sshClosed = true;
        },
      },
    );
    expect(sshOpen.ok).toBe(true);
    if (sshOpen.ok) {
      expect(sshOpen.session.send(new TextEncoder().encode('hello-bytes-check'))).toBe(
        true,
      );
      await waitFor(
        () => Buffer.concat(received).toString('utf8').includes('echo:hello-bytes-check'),
        'ssh echo received',
      );
      sshOpen.session.close('completed', 'done');
      await waitFor(() => sshClosed, 'ssh closed');
    }
    await waitFor(() => {
      try {
        const lines = readFileSync(auditPathB, 'utf8')
          .trim()
          .split('\n')
          .filter(Boolean)
          .map((l) =>
            AuditRecordSchema.parse(Reflect.get(Object(JSON.parse(l)), 'event')),
          );
        return lines.some(
          (row) =>
            row.kind === 'ssh-close' &&
            row.transport === 'direct' &&
            row.callerToTargetBytes >= 17 &&
            row.targetToCallerBytes >= 22,
        );
      } catch {
        return false;
      }
    }, 'beta audit recorded real SSH byte counts');

    // Item 12: connect a raw TLS socket for gamma WITHOUT sending direct:hello yet, then revoke
    // gamma's pin in live config update -> handshaking socket is closed immediately!
    const idGamma = loadOrCreateDirectIdentity(join(dir, 'g.crt'), join(dir, 'g.key'));
    await beta.update(
      NodeConfigSchema.parse({
        ...cfgB,
        direct: {
          ...cfgB.direct,
          peers: {
            alpha: { certSha256: idA.certSha256 },
            gamma: { certSha256: idGamma.certSha256 },
          },
        },
      }),
    );
    const pendingGamma = await startRawPeer(portB, 'gamma', idGamma, {
      sendHello: false,
    });
    await Bun.sleep(40);
    expect(pendingGamma.closed).toBe(false);

    // Revoke gamma while direct:hello has not been sent yet.
    await beta.update(
      NodeConfigSchema.parse({
        ...cfgB,
        direct: {
          ...cfgB.direct,
          peers: { alpha: { certSha256: idA.certSha256 } },
        },
      }),
    );
    await waitFor(
      () => pendingGamma.closed,
      'handshaking gamma closed immediately on pin revocation',
    );
  });

  test('13: 32 concurrent 1 MiB direct responses all succeed via bulk backpressure while small pings bypass them via high queue', async () => {
    const dir = makeTempDir('sw-r13-');
    const svc = await startDemoService(dir);
    const idA = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idB = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const portB = await freePort();
    const proxy = await startDelayBlackholeProxy(portB, {
      rateBytesPerSec: 20 * 1024 * 1024,
    });

    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'b.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        services: {
          bindings: [svc.binding],
          grants: [
            {
              caller: 'alpha',
              target: 'beta',
              service: 'demo',
              scope: { kind: 'service-read' },
            },
          ],
          namespaces: [],
          descriptors: [],
          dropInDir: null,
        },
        direct: {
          enabled: true,
          port: portB,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'b.crt'),
          keyPath: join(dir, 'b.key'),
          peersCachePath: join(dir, 'b-peers.json'),
          peers: { alpha: { certSha256: idA.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta.stop());

    const cacheA = join(dir, 'a-peers.json');
    writePeersCache(cacheA, { beta: proxy.port });
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA,
          peers: { beta: { certSha256: idB.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => alpha.stop());
    const client = createWireClient({ socketPath: join(dir, 'a.sock') });
    cleanups.push(() => client.close());
    await waitFor(
      async () =>
        (await client.status()).direct?.peers.some(
          (p) => p.nodeId === 'beta' && p.state === 'ready',
        ) === true,
      'alpha ready for item 13',
    );

    // Warm up and verify both full-speed (rate=0) and 20 MB/s bursts of 32 x 1 MiB responses.
    proxy.state.rateBytesPerSec = 0;
    const fastBurst = await Promise.all(
      Array.from({ length: 32 }, () =>
        client.invokeService({
          to: 'beta',
          service: 'demo',
          revision: '1',
          operation: 'ping',
          payload: JSON.stringify({ big: 1_000_000 }),
          timeoutMs: 25_000,
        }),
      ),
    );
    expect(
      fastBurst.every(
        (r) => r.outcome.status === 'response' && r.outcome.httpStatus === 200,
      ),
    ).toBe(true);

    // Now pace the link at 20 MB/s and launch 32 x 1 MiB calls + small high-priority pings.
    proxy.state.rateBytesPerSec = 20 * 1024 * 1024;
    let bigFinished = 0;
    const bigBurstPromise = Promise.all(
      Array.from({ length: 32 }, async () => {
        const res = await client.invokeService({
          to: 'beta',
          service: 'demo',
          revision: '1',
          operation: 'ping',
          payload: JSON.stringify({ big: 1_000_000 }),
          timeoutMs: 25_000,
        });
        bigFinished += 1;
        return res;
      }),
    );
    // Wait until the burst is actively draining, then verify small pings complete ahead of the tail.
    await waitFor(() => bigFinished >= 1, 'first large response arrived');
    const smallOutcomes = [];
    let bigCompletedWhenFirstPingDone = 32;
    for (let i = 0; i < 3; i += 1) {
      smallOutcomes.push(
        await client.invokeService({
          to: 'beta',
          service: 'demo',
          revision: '1',
          operation: 'ping',
          payload: '{}',
          timeoutMs: 10_000,
        }),
      );
      if (i === 0) bigCompletedWhenFirstPingDone = bigFinished;
    }
    const pacedBurst = await bigBurstPromise;
    expect(
      pacedBurst.every(
        (r) => r.outcome.status === 'response' && r.outcome.httpStatus === 200,
      ),
    ).toBe(true);
    expect(
      smallOutcomes.every(
        (r) => r.outcome.status === 'response' && r.outcome.httpStatus === 200,
      ),
    ).toBe(true);
    // In one queue the first ping would follow every large response asked for before it. The next two
    // wait for what the kernel already holds, which can be the whole tail on Linux.
    expect(bigCompletedWhenFirstPingDone).toBeLessThan(32);
    expect(proxy.state.conns).toBe(1);
    const peer = (await client.status()).direct?.peers.find((p) => p.nodeId === 'beta');
    expect(peer?.state).toBe('ready');
    expect(peer?.lastError).toBeNull();
  });

  test('14: slow 60 KB/s and 100 KB/s 1 MiB frames survive via inbound byte liveness while silent blackhole still drops promptly', async () => {
    const dir = makeTempDir('sw-r14-');
    const svc = await startDemoService(dir);
    const idA = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idB = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const portB = await freePort();
    const proxy = await startDelayBlackholeProxy(portB, { rateBytesPerSec: 100_000 });

    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'b.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        services: {
          bindings: [svc.binding],
          grants: [
            {
              caller: 'alpha',
              target: 'beta',
              service: 'demo',
              scope: { kind: 'service-read' },
            },
          ],
          namespaces: [],
          descriptors: [],
          dropInDir: null,
        },
        direct: {
          enabled: true,
          port: portB,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'b.crt'),
          keyPath: join(dir, 'b.key'),
          peersCachePath: join(dir, 'b-peers.json'),
          peers: { alpha: { certSha256: idA.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta.stop());

    const cacheA = join(dir, 'a-peers.json');
    writePeersCache(cacheA, { beta: proxy.port });
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA,
          peers: { beta: { certSha256: idB.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => alpha.stop());
    const client = createWireClient({ socketPath: join(dir, 'a.sock') });
    cleanups.push(() => client.close());
    await waitFor(
      async () =>
        (await client.status()).direct?.peers.some(
          (p) => p.nodeId === 'beta' && p.state === 'ready',
        ) === true,
      'alpha ready for item 14',
    );

    // 100 KB/s: single 1 MiB response (> 5 s) succeeds cleanly.
    const slow100 = await client.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: JSON.stringify({ big: 1_000_000 }),
      timeoutMs: 25_000,
    });
    expect(slow100.outcome.status).toBe('response');
    if (slow100.outcome.status === 'response')
      expect(slow100.outcome.httpStatus).toBe(200);

    // 60 KB/s: wait for previous pacing timer to finish, then verify 1 MiB response (~10 s) succeeds.
    await proxy.waitIdle();
    proxy.state.rateBytesPerSec = 60_000;
    const slow60 = await client.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: JSON.stringify({ big: 1_000_000 }),
      timeoutMs: 25_000,
    });
    expect(slow60.outcome.status).toBe('response');
    if (slow60.outcome.status === 'response') expect(slow60.outcome.httpStatus).toBe(200);
    expect(proxy.state.conns).toBe(1);

    // Negative control: a real silent blackhole with an active stream still drops via active watchdog.
    await proxy.waitIdle();
    proxy.state.rateBytesPerSec = 0;
    const stream = client.stream({
      to: 'beta',
      source: {
        kind: 'service',
        service: 'demo',
        revision: '1',
        operation: 'quiet',
        payload: '{}',
      },
      timeoutMs: 20_000,
    });
    const first = await stream.next();
    expect(first.done).toBe(false);
    proxy.state.black = true;
    const next = await stream.next();
    expect(next.done).toBe(false);
    expect(next.value?.kind).toBe('error');
    const st = (await client.status()).direct?.peers.find((p) => p.nodeId === 'beta');
    expect(st?.lastError?.startsWith('silent-disconnect-active-')).toBe(true);
  });

  test('14b: silent blackhole mid-large-response closes strictly on activeSilenceTimeoutMs without burst delay', async () => {
    const dir = makeTempDir('sw-r14b-');
    const svc = await startDemoService(dir);
    const idA = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idB = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const portB = await freePort();
    const proxy = await startDelayBlackholeProxy(portB, { rateBytesPerSec: 250_000 });

    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'b.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        services: {
          bindings: [svc.binding],
          grants: [
            {
              caller: 'alpha',
              target: 'beta',
              service: 'demo',
              scope: { kind: 'service-read' },
            },
          ],
          namespaces: [],
          descriptors: [],
          dropInDir: null,
        },
        direct: {
          enabled: true,
          port: portB,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'b.crt'),
          keyPath: join(dir, 'b.key'),
          peersCachePath: join(dir, 'b-peers.json'),
          peers: { alpha: { certSha256: idA.certSha256 } },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta.stop());

    const cacheA = join(dir, 'a-peers.json');
    writePeersCache(cacheA, { beta: proxy.port });
    const alpha = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA,
          peers: { beta: { certSha256: idB.certSha256 } },
        },
      }),
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      {
        directTiming: {
          activeHeartbeatIntervalMs: 300,
          activeSilenceTimeoutMs: 900,
        },
      },
    );
    cleanups.push(() => alpha.stop());
    await waitFor(
      async () =>
        (await alpha.status()).direct?.peers.some(
          (p) => p.nodeId === 'beta' && p.state === 'ready',
        ) === true,
      'alpha ready for item 14b',
    );

    const chunksBefore = proxy.state.downChunks;
    const callPromise = alpha.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: JSON.stringify({ big: 1_000_000 }),
      timeoutMs: 25_000,
    });
    // Wait until large response bytes are actively flowing, then cut silently mid-frame.
    await waitFor(() => proxy.state.downChunks > chunksBefore, 'large frame started');
    await Bun.sleep(400);
    proxy.state.black = true;
    const outcome = await callPromise;
    expect(outcome.status).toBe('failure');
    if (outcome.status === 'failure') expect(outcome.delivery).toBe('unknown');
    const st = (await alpha.status()).direct?.peers.find((p) => p.nodeId === 'beta');
    const match = /^silent-disconnect-active-(\d+)ms$/.exec(st?.lastError ?? '');
    expect(match).not.toBeNull();
    // Without the old 15 s burst grace, silentMs matches activeSilenceTimeoutMs (~900 ms), nowhere near 5-15 s.
    expect(Number(match?.[1])).toBeLessThan(2_500);
  });
});
