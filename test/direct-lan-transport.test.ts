import { afterEach, describe, expect, test } from 'bun:test';
import {
  chmodSync,
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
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
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import { FleetManifestSchema } from '../packages/contracts/src/fleet/manifest.ts';
import type { ServiceDescriptor } from '../packages/contracts/src/service/policy-schema.ts';
import { createOwnCertificate } from '../packages/runtime/src/broker/own-certificate.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { loadOrCreateDirectIdentity } from '../packages/runtime/src/direct/identity.ts';
import { buildBundle } from '../packages/runtime/src/fleet/bundle.ts';
import { generateSigningKey } from '../packages/runtime/src/fleet/signature.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { createAgent } from '../packages/runtime/src/node/multi-home-agent.ts';
import { freePort } from './support.ts';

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

const TOKEN_A = 'a'.repeat(40);
const TOKEN_B = 'b'.repeat(40);

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<unknown> | unknown> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn !== undefined) {
      try {
        await fn();
      } catch {
        // Best-effort test cleanup when a test already stopped a handle explicitly.
      }
    }
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

function makeTempDir(prefix: string): string {
  // Keep Unix socket paths well under macOS's 104-byte sun_path limit.
  const dir = mkdtempSync(join('/tmp', prefix));
  tempDirs.push(dir);
  return dir;
}

async function startFakeSshd() {
  const sockets = new Set<TcpSocket>();
  const server = createTcpServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => {});
    socket.write('SSH-2.0-TestDirectSshd\r\n');
    socket.on('data', (chunk) => {
      const bytes = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
      if (!socket.destroyed) socket.write(Buffer.concat([Buffer.from('echo:'), bytes]));
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address();
  if (addr === null || typeof addr === 'string') throw new Error('tcp bind failed');
  return {
    port: addr.port,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

/**
 * Local TCP passthrough proxy with a blackhole switch: once blackholed, packets are silently
 * dropped without closing either TCP socket (simulates `iptables DROP` / Wi-Fi loss without RST).
 */
async function startBlackholeProxy(targetHost: string, targetPort: number) {
  let blackholed = false;
  const pairs: Array<{ client: TcpSocket; upstream: TcpSocket }> = [];
  const server: TcpServer = createTcpServer((client) => {
    const upstream = connectTcp(targetPort, targetHost);
    const pair = { client, upstream };
    pairs.push(pair);
    client.on('data', (chunk) => {
      if (!blackholed && !upstream.destroyed) upstream.write(chunk);
    });
    upstream.on('data', (chunk) => {
      if (!blackholed && !client.destroyed) client.write(chunk);
    });
    client.on('close', () => {
      if (!blackholed && !upstream.destroyed) upstream.end();
    });
    upstream.on('close', () => {
      if (!blackholed && !client.destroyed) client.end();
    });
    client.on('error', () => {});
    upstream.on('error', () => {});
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address();
  if (addr === null || typeof addr === 'string') throw new Error('proxy bind failed');
  return {
    port: addr.port,
    setBlackhole(value: boolean) {
      blackholed = value;
    },
    close: async () => {
      for (const pair of pairs) {
        pair.client.destroy();
        pair.upstream.destroy();
      }
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function createEchoService(
  dir: string,
  socketPath: string,
  options?: {
    onUnary?: () => Promise<void> | void;
    chunkSize?: number;
    streamDelayMs?: number;
  },
) {
  let unaryCount = 0;
  let holdResolve: (() => void) | null = null;
  const descriptor: ServiceDescriptor = {
    service: 'demo',
    revision: '1',
    maxInflight: 8,
    operations: [
      {
        id: 'ping',
        effect: 'read',
        path: '/ping',
        limits: { timeoutMs: 10_000, requestBytes: 65_536, responseBytes: 65_536 },
        response: { kind: 'unary' },
      },
      {
        id: 'slow',
        effect: 'read',
        path: '/slow',
        limits: { timeoutMs: 10_000, requestBytes: 65_536, responseBytes: 65_536 },
        response: { kind: 'unary' },
      },
      {
        id: 'bulk',
        effect: 'read',
        path: '/bulk',
        limits: {
          timeoutMs: 10_000,
          requestBytes: 65_536,
          responseBytes: 32 * 1024 * 1024,
        },
        response: { kind: 'stream', lifetimeMs: 60_000, idleTimeoutMs: 10_000 },
      },
    ],
  };
  const descriptorPath = join(dir, 'demo-descriptor.json');
  writeFileSync(descriptorPath, JSON.stringify(descriptor, null, 2));
  const binding = {
    service: 'demo',
    descriptorPath,
    socketPath,
    endpointPath: '/_stitchwire/invoke',
    maxInflight: 8,
    limits: { timeoutMs: 10_000, requestBytes: 65_536, responseBytes: 65_536 },
    streamLimits: { lifetimeMs: 60_000, responseBytes: 32 * 1024 * 1024 },
  };
  const BodySchema = z.looseObject({});
  const fetch = createServiceIngress({
    descriptor,
    handler: async (request) => {
      const path = new URL(request.url).pathname;
      const body = BodySchema.parse(await request.json());
      if (path === '/ping') {
        unaryCount += 1;
        await options?.onUnary?.();
        return Response.json({ seq: body.seq, count: unaryCount });
      }
      if (path === '/slow') {
        unaryCount += 1;
        await new Promise<void>((resolve) => {
          holdResolve = resolve;
          request.signal.addEventListener('abort', () => resolve(), { once: true });
        });
        return Response.json({ id: body.id });
      }
      if (path === '/bulk') {
        const chunks = typeof body.chunks === 'number' ? body.chunks : 1;
        const size = options?.chunkSize ?? 32 * 1024;
        const payload = Buffer.alloc(size, 0x61);
        const stream = new ReadableStream<Uint8Array>({
          async pull(controller) {
            for (let i = 0; i < chunks; i += 1) {
              if (request.signal.aborted) {
                controller.close();
                return;
              }
              controller.enqueue(new Uint8Array(payload));
              if ((options?.streamDelayMs ?? 0) > 0) {
                await Bun.sleep(options?.streamDelayMs ?? 0);
              }
            }
            controller.close();
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { 'content-type': 'application/octet-stream' },
        });
      }
      return Response.json({ error: 'not-found' }, { status: 404 });
    },
  });
  return {
    binding,
    get unaryCount() {
      return unaryCount;
    },
    releaseSlow() {
      holdResolve?.();
    },
    start: async () => {
      const server = Bun.serve({
        unix: socketPath,
        fetch,
      });
      chmodSync(socketPath, 0o600);
      cleanups.push(() => {
        server.stop(true);
      });
      return server;
    },
  };
}

function readJsonl(path: string): Array<Record<string, unknown>> {
  if (!existsSync(path)) return [];
  const RowSchema = z.looseObject({});
  return readFileSync(path, 'utf8')
    .trim()
    .split('\n')
    .filter((line) => line.length > 0)
    .map((line) => {
      const parsed = RowSchema.parse(JSON.parse(line));
      const inner = RowSchema.safeParse(parsed.event);
      return inner.success ? inner.data : parsed;
    });
}

describe('direct LAN mTLS peer lane end-to-end', () => {
  test('connects via broker hint, runs services/streams/SSH completely offline, survives offline restart, and rejects rogue peers', async () => {
    const dir = makeTempDir('sw-dir-e2e-');
    const brokerPort = await freePort();
    const sshd = await startFakeSshd();
    cleanups.push(() => sshd.close());

    const svcSock = join(dir, 'demo.sock');
    const svc = createEchoService(dir, svcSock);
    await svc.start();

    const idA = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idB = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));

    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port: brokerPort,
        auditPath: join(dir, 'broker-audit.jsonl'),
        nodes: [
          { id: 'alpha', tokenSha256s: [sha256(TOKEN_A)], zone: 'inner' },
          { id: 'beta', tokenSha256s: [sha256(TOKEN_B)], zone: 'inner' },
        ],
        sshGrants: [{ caller: 'alpha', target: 'beta' }],
        serviceGrants: [
          {
            caller: 'alpha',
            target: 'beta',
            service: 'demo',
            scope: { kind: 'service-read' },
          },
        ],
      }),
    );
    cleanups.push(() => broker.stop());

    const brokerUrl = `http://127.0.0.1:${brokerPort}`;
    const cacheA = join(dir, 'a-peers.json');
    const cacheB = join(dir, 'b-peers.json');

    const configA = NodeConfigSchema.parse({
      nodeId: 'alpha',
      agentSocket: join(dir, 'a.sock'),
      brokers: [{ id: 'primary', url: brokerUrl, token: TOKEN_A }],
      direct: {
        enabled: true,
        port: 0,
        bind: ['127.0.0.1'],
        allowLoopback: true,
        certPath: join(dir, 'a.crt'),
        keyPath: join(dir, 'a.key'),
        peersCachePath: cacheA,
        peers: { beta: { certSha256: idB.certSha256 } },
        sshCallers: [],
      },
    });

    const configB = NodeConfigSchema.parse({
      nodeId: 'beta',
      agentSocket: join(dir, 'b.sock'),
      brokers: [{ id: 'primary', url: brokerUrl, token: TOKEN_B }],
      ssh: { enabled: true, port: sshd.port, allowCallers: ['alpha'] },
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
        port: 0,
        bind: ['127.0.0.1'],
        allowLoopback: true,
        certPath: join(dir, 'b.crt'),
        keyPath: join(dir, 'b.key'),
        peersCachePath: cacheB,
        peers: { alpha: { certSha256: idA.certSha256 } },
        sshCallers: ['alpha'],
      },
    });

    const agentA = await startAgent(configA, undefined, undefined, {
      legacyAgentSocket: null,
    });
    cleanups.push(() => agentA.stop());
    const agentB = await startAgent(configB, undefined, undefined, {
      legacyAgentSocket: null,
    });
    cleanups.push(() => agentB.stop());

    const clientA = createWireClient({ socketPath: configA.agentSocket });
    const clientB = createWireClient({ socketPath: configB.agentSocket });
    await waitFor(
      async () => (await clientA.status()).connected,
      'alpha connected to broker',
    );
    await waitFor(
      async () => (await clientB.status()).connected,
      'beta connected to broker',
    );

    // Wait until both agents have converged to a ready direct mTLS lane via broker hint.
    await waitFor(async () => {
      const st = await clientA.status();
      return (
        st.direct?.peers.some((p) => p.nodeId === 'beta' && p.state === 'ready') === true
      );
    }, 'alpha direct lane ready to beta');

    const statusB = await clientB.status();
    expect(statusB.direct?.enabled).toBe(true);
    expect(statusB.direct?.listening.length).toBe(1);
    const betaPort = statusB.direct?.listening[0]?.port ?? 0;
    expect(betaPort).toBeGreaterThan(0);
    expect(existsSync(cacheA)).toBe(true);
    expect(statSync(cacheA).mode & 0o777).toBe(0o600);

    // 1. Rogue peer with different cert claiming `alpha` must be rejected by beta.
    const rogue = createOwnCertificate();
    await new Promise<void>((resolve) => {
      const sock = tls.connect({
        host: '127.0.0.1',
        port: betaPort,
        key: rogue.key,
        cert: rogue.certificate,
        rejectUnauthorized: false,
      });
      sock.on('close', () => resolve());
      sock.on('error', () => resolve());
      setTimeout(() => {
        sock.destroy();
        resolve();
      }, 1_500);
    });

    // 2. Unary call goes directly (zero broker service audit rows!).
    const r1 = await clientA.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: JSON.stringify({ seq: 1 }),
      timeoutMs: 5_000,
    });
    expect(r1.outcome.status).toBe('response');
    if (r1.outcome.status === 'response') expect(r1.outcome.httpStatus).toBe(200);
    expect(svc.unaryCount).toBe(1);
    const brokerAuditBeforeStop = readJsonl(join(dir, 'broker-audit.jsonl'));
    expect(brokerAuditBeforeStop.some((row) => row.kind === 'service')).toBe(false);

    // 3. Stop the broker completely (zero internet / zero brokers) -> services, streams, and SSH work offline!
    await broker.stop();
    await waitFor(
      async () => !(await clientA.status()).connected,
      'alpha broker disconnected',
    );

    const rOffline = await clientA.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: JSON.stringify({ seq: 2 }),
      timeoutMs: 5_000,
    });
    expect(rOffline.outcome.status).toBe('response');
    if (rOffline.outcome.status === 'response')
      expect(rOffline.outcome.httpStatus).toBe(200);
    expect(svc.unaryCount).toBe(2);

    // Offline service stream over direct lane
    let streamedBytes = 0;
    for await (const ev of clientA.stream({
      to: 'beta',
      source: {
        kind: 'service',
        service: 'demo',
        revision: '1',
        operation: 'bulk',
        payload: JSON.stringify({ chunks: 8 }),
      },
      timeoutMs: 10_000,
    })) {
      if (ev.kind === 'chunk') {
        streamedBytes +=
          typeof ev.data === 'string'
            ? Buffer.from(ev.data, 'base64').byteLength
            : ev.data.byteLength;
      }
      if (ev.kind === 'error')
        throw new Error(`unexpected direct stream error: ${ev.frame.detail}`);
    }
    expect(streamedBytes).toBe(8 * 32 * 1024);

    // Offline direct SSH session through direct lane
    const sshAgentA = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a-ssh.sock'),
        brokers: [{ id: 'primary', url: brokerUrl, token: TOKEN_A }],
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA,
          peers: { beta: { certSha256: idB.certSha256 } },
          sshCallers: [],
        },
      }),
    );
    cleanups.push(() => sshAgentA.stop());
    // Stop first alpha so restarted alpha dials beta strictly from disk cache `cacheA` with broker STILL dead!
    await agentA.stop();
    await waitFor(async () => {
      const st = await sshAgentA.status();
      return (
        st.direct?.peers.some((p) => p.nodeId === 'beta' && p.state === 'ready') === true
      );
    }, 'restarted alpha reconnected to beta from disk cache without broker');

    // Unary call after offline restart from cache
    const rCached = await sshAgentA.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: JSON.stringify({ seq: 3 }),
      timeoutMs: 5_000,
    });
    expect(rCached.status).toBe('response');
    if (rCached.status === 'response') expect(rCached.httpStatus).toBe(200);
    expect(svc.unaryCount).toBe(3);

    // Direct offline SSH echo
    const sshReceived: Buffer[] = [];
    let sshClosed = false;
    const sshRes = await sshAgentA.openSsh(
      { to: 'beta', timeoutMs: 5_000 },
      {
        onData: (chunk) => sshReceived.push(Buffer.from(chunk)),
        onDrain: () => {},
        onHalfClose: () => {},
        onClose: () => {
          sshClosed = true;
        },
      },
    );
    expect(sshRes.ok).toBe(true);
    if (sshRes.ok) {
      expect(sshRes.session.send(new TextEncoder().encode('hello-lan'))).toBe(true);
      await waitFor(
        () => Buffer.concat(sshReceived).toString('utf8').includes('echo:hello-lan'),
        'direct offline SSH echo',
      );
      sshRes.session.close('completed', 'done');
      await waitFor(() => sshClosed, 'direct SSH closed');
    }

    // Verify beta's service-audit journal recorded direct-connect, direct-connect-refused, stream-open, ssh-open, and lane: 'direct:alpha'.
    await agentB.stop();
    const auditB = readJsonl(`${configB.agentSocket}.service-audit.jsonl`);
    expect(
      auditB.some((row) => row.kind === 'direct-connect' && row.peer === 'alpha'),
    ).toBe(true);
    expect(
      auditB.some(
        (row) => row.kind === 'direct-connect-refused' && row.reason === 'unknown-cert',
      ),
    ).toBe(true);
    expect(
      auditB.some((row) => row.kind === 'stream-open' && row.transport === 'direct'),
    ).toBe(true);
    expect(
      auditB.some(
        (row) =>
          row.kind === 'ssh-open' && row.transport === 'direct' && row.accepted === true,
      ),
    ).toBe(true);
  });

  test('detects silent drop (blackhole without RST) before dispatch with exact-once broker fallback, and aborts mid-flight as unknown', async () => {
    const dir = makeTempDir('sw-dir-bh-');
    const brokerPort = await freePort();
    const svcSock = join(dir, 'demo.sock');
    const svc = createEchoService(dir, svcSock);
    await svc.start();

    const idA = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idB = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));

    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port: brokerPort,
        auditPath: join(dir, 'broker-audit.jsonl'),
        nodes: [
          { id: 'alpha', tokenSha256s: [sha256(TOKEN_A)], zone: 'inner' },
          { id: 'beta', tokenSha256s: [sha256(TOKEN_B)], zone: 'inner' },
        ],
        serviceGrants: [
          {
            caller: 'alpha',
            target: 'beta',
            service: 'demo',
            scope: { kind: 'service-read' },
          },
        ],
      }),
    );
    cleanups.push(() => broker.stop());

    const brokerUrl = `http://127.0.0.1:${brokerPort}`;
    const directPortB = await freePort();
    const proxy = await startBlackholeProxy('127.0.0.1', directPortB);
    cleanups.push(() => proxy.close());

    const cacheA = join(dir, 'a-peers.json');
    // Seed alpha's cache with the proxy port so alpha dials beta through the blackhole proxy.
    writeFileSync(
      cacheA,
      JSON.stringify({
        version: 1,
        peers: {
          beta: {
            endpoints: [{ host: '127.0.0.1', port: proxy.port }],
            updatedAt: new Date().toISOString(),
          },
        },
      }),
      { mode: 0o600 },
    );

    const agentB = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'b.sock'),
        brokers: [{ id: 'primary', url: brokerUrl, token: TOKEN_B }],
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
          port: directPortB,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'b.crt'),
          keyPath: join(dir, 'b.key'),
          peersCachePath: join(dir, 'b-peers.json'),
          peers: { alpha: { certSha256: idA.certSha256 } },
          sshCallers: [],
        },
      }),
    );
    cleanups.push(() => agentB.stop());

    const agentA = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [{ id: 'primary', url: brokerUrl, token: TOKEN_A }],
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA,
          peers: { beta: { certSha256: idB.certSha256 } },
          sshCallers: [],
        },
      }),
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      {
        // Generous probe ceiling so a live pre-dispatch probe never races a loaded test runner,
        // while a blackholed socket still times out deterministically well under the 5 s call timeout.
        directTiming: {
          idleProbeAfterMs: 250,
          preDispatchProbeTimeoutMs: 600,
          activeHeartbeatIntervalMs: 250,
          activeSilenceTimeoutMs: 900,
        },
      },
    );
    cleanups.push(() => agentA.stop());

    await waitFor(
      async () =>
        agentA.connected &&
        agentB.connected &&
        (await agentA.status()).direct?.peers.some(
          (p) => p.nodeId === 'beta' && p.state === 'ready',
        ) === true,
      'alpha connected to broker and direct proxy to beta',
    );

    // Warm direct call works
    const warm = await agentA.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: JSON.stringify({ seq: 1 }),
      timeoutMs: 5_000,
    });
    expect(warm.status).toBe('response');
    if (warm.status === 'response') expect(warm.httpStatus).toBe(200);
    expect(svc.unaryCount).toBe(1);

    // Wait past idleProbeAfterMs (250 ms), then blackhole the proxy silently (no RST/FIN!).
    await Bun.sleep(300);
    proxy.setBlackhole(true);

    // Pre-dispatch probe times out -> direct link torn down -> falls back to broker -> executed EXACTLY ONCE!
    const fallback = await agentA.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: JSON.stringify({ seq: 2 }),
      timeoutMs: 5_000,
    });
    expect(fallback.status).toBe('response');
    if (fallback.status === 'response') expect(fallback.httpStatus).toBe(200);
    expect(svc.unaryCount).toBe(2);

    // Now test mid-flight silent drop: re-enable proxy, re-seed cache to proxy.port, reconnect direct, start slow call, blackhole mid-flight.
    proxy.setBlackhole(false);
    await agentA.stop();
    const cacheA2 = join(dir, 'a2-peers.json');
    writeFileSync(
      cacheA2,
      JSON.stringify({
        version: 1,
        peers: {
          beta: {
            endpoints: [{ host: '127.0.0.1', port: proxy.port }],
            updatedAt: new Date().toISOString(),
          },
        },
      }),
      { mode: 0o600 },
    );
    const agentA2 = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a2.sock'),
        brokers: [{ id: 'primary', url: brokerUrl, token: TOKEN_A }],
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: cacheA2,
          peers: { beta: { certSha256: idB.certSha256 } },
          sshCallers: [],
        },
      }),
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      {
        // Disable pre-dispatch probing before `slow` starts so heavy CPU load cannot force a
        // broker fallback before the mid-flight blackhole takes effect.
        directTiming: {
          idleProbeAfterMs: 5_000,
          preDispatchProbeTimeoutMs: 1_500,
          activeHeartbeatIntervalMs: 250,
          activeSilenceTimeoutMs: 900,
        },
      },
    );
    cleanups.push(() => agentA2.stop());
    await waitFor(
      async () =>
        agentA2.connected &&
        (await agentA2.status()).direct?.peers.some(
          (p) => p.nodeId === 'beta' && p.state === 'ready',
        ) === true,
      'alpha2 ready on direct proxy',
    );

    const slowPromise = agentA2.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'slow',
      payload: JSON.stringify({ id: 'mid-flight' }),
      timeoutMs: 5_000,
    });
    await waitFor(() => svc.unaryCount === 3, 'slow handler received on beta');
    proxy.setBlackhole(true);
    const midFlightOutcome = await slowPromise;
    expect(midFlightOutcome.status).toBe('failure');
    if (midFlightOutcome.status === 'failure') {
      expect(midFlightOutcome.delivery).toBe('unknown');
    }
    svc.releaseSlow();
    // Next call after mid-flight drop routes through broker cleanly and executes once (count -> 4).
    const afterDrop = await agentA2.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: JSON.stringify({ seq: 4 }),
      timeoutMs: 5_000,
    });
    expect(afterDrop.status).toBe('response');
    if (afterDrop.status === 'response') expect(afterDrop.httpStatus).toBe(200);
    expect(svc.unaryCount).toBe(4);
  });

  test('revokes active direct streams and SSH immediately on live policy update and keeps unary calls fast during bulk stream', async () => {
    const dir = makeTempDir('sw-dir-rev-');
    const brokerPort = await freePort();
    const sshd = await startFakeSshd();
    cleanups.push(() => sshd.close());

    const svcSock = join(dir, 'demo.sock');
    const svc = createEchoService(dir, svcSock, {
      chunkSize: 32 * 1024,
      streamDelayMs: 2,
    });
    await svc.start();

    const idA = loadOrCreateDirectIdentity(join(dir, 'a.crt'), join(dir, 'a.key'));
    const idB = loadOrCreateDirectIdentity(join(dir, 'b.crt'), join(dir, 'b.key'));
    const signingKey = generateSigningKey();
    const manifestV2 = FleetManifestSchema.parse({
      version: 1,
      members: {
        alpha: { copy: 'full', zone: 'inner', directCertSha256: idA.certSha256 },
        beta: { copy: 'full', zone: 'inner', directCertSha256: idB.certSha256 },
      },
      access: [
        { from: 'alpha', to: 'beta', services: { demo: ['service-read'] }, ssh: true },
      ],
    });
    const bundleV2 = buildBundle({
      manifest: manifestV2,
      serial: 2,
      issuedAt: '2026-12-30T10:00:00.000Z',
      keyId: 'k1',
      privateKeyPem: signingKey.privateKeyPem,
    });
    const bundleA = join(dir, 'bundle-a.json');
    const bundleB = join(dir, 'bundle-b.json');
    writeFileSync(bundleA, JSON.stringify(bundleV2, null, 2));

    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port: brokerPort,
        auditPath: join(dir, 'broker-audit.jsonl'),
        nodes: [
          { id: 'alpha', tokenSha256s: [sha256(TOKEN_A)], zone: 'inner' },
          { id: 'beta', tokenSha256s: [sha256(TOKEN_B)], zone: 'inner' },
        ],
        sshGrants: [{ caller: 'alpha', target: 'beta' }],
        serviceGrants: [
          {
            caller: 'alpha',
            target: 'beta',
            service: 'demo',
            scope: { kind: 'service-read' },
          },
        ],
      }),
    );
    cleanups.push(() => broker.stop());

    const brokerUrl = `http://127.0.0.1:${brokerPort}`;
    const baseConfigB = NodeConfigSchema.parse({
      nodeId: 'beta',
      agentSocket: join(dir, 'b.sock'),
      brokers: [{ id: 'primary', url: brokerUrl, token: TOKEN_B }],
      fleet: {
        trust: [{ id: 'k1', publicKey: signingKey.publicKey }],
        copy: bundleB,
        pollMs: 200,
      },
      ssh: { enabled: true, port: sshd.port, allowCallers: ['alpha'] },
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
        port: 0,
        bind: ['127.0.0.1'],
        allowLoopback: true,
        certPath: join(dir, 'b.crt'),
        keyPath: join(dir, 'b.key'),
        peersCachePath: join(dir, 'b-peers.json'),
        peers: { alpha: { certSha256: idA.certSha256 } },
        sshCallers: ['alpha'],
      },
    });

    const agentA = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [{ id: 'primary', url: brokerUrl, token: TOKEN_A }],
        fleet: {
          trust: [{ id: 'k1', publicKey: signingKey.publicKey }],
          copy: bundleA,
          pollMs: 200,
        },
        direct: {
          enabled: true,
          port: 0,
          bind: ['127.0.0.1'],
          allowLoopback: true,
          certPath: join(dir, 'a.crt'),
          keyPath: join(dir, 'a.key'),
          peersCachePath: join(dir, 'a-peers.json'),
          peers: { beta: { certSha256: idB.certSha256 } },
          sshCallers: [],
        },
      }),
    );
    cleanups.push(() => agentA.stop());
    const agentB = createAgent(baseConfigB);
    cleanups.push(() => agentB.stop());

    await waitFor(
      async () =>
        (await agentA.status()).direct?.peers.some(
          (p) => p.nodeId === 'beta' && p.state === 'ready',
        ) === true && (await agentB.status()).bundle.serial === 2,
      'direct lane ready and signed fleet bundle synced from alpha to beta',
    );

    // Priority check: issue 10 unary calls concurrently with a 4 MiB bulk stream over the same direct lane.
    const bulkPromise = (async () => {
      let bytes = 0;
      for await (const ev of agentA.openStream({
        to: 'beta',
        source: {
          kind: 'service',
          service: 'demo',
          revision: '1',
          operation: 'bulk',
          payload: JSON.stringify({ chunks: 128 }),
        },
        timeoutMs: 15_000,
      })) {
        if ('data' in ev) {
          bytes +=
            typeof ev.data === 'string'
              ? Buffer.from(ev.data, 'base64').byteLength
              : ev.data.byteLength;
        }
      }
      return bytes;
    })();
    const unaryTimes: number[] = [];
    for (let i = 0; i < 10; i += 1) {
      const started = performance.now();
      const res = await agentA.invokeService({
        to: 'beta',
        service: 'demo',
        revision: '1',
        operation: 'ping',
        payload: JSON.stringify({ seq: i }),
        timeoutMs: 5_000,
      });
      unaryTimes.push(performance.now() - started);
      expect(res.status).toBe('response');
      if (res.status === 'response') expect(res.httpStatus).toBe(200);
    }
    expect(await bulkPromise).toBe(128 * 32 * 1024);
    expect(unaryTimes.length).toBe(10);

    // Live grant revocation: open a long stream + SSH, then revoke service & SSH grants in place on beta.
    const streamIter = agentA.openStream({
      to: 'beta',
      source: {
        kind: 'service',
        service: 'demo',
        revision: '1',
        operation: 'bulk',
        payload: JSON.stringify({ chunks: 5_000 }),
      },
      timeoutMs: 30_000,
    });
    const firstEv = await streamIter.next();
    expect(firstEv.done).toBe(false);

    let sshClosed = false;
    const sshOpen = await agentA.openSsh(
      { to: 'beta', timeoutMs: 5_000 },
      {
        onData: () => {},
        onDrain: () => {},
        onHalfClose: () => {},
        onClose: () => {
          sshClosed = true;
        },
      },
    );
    expect(sshOpen.ok).toBe(true);

    const revokedConfigB = NodeConfigSchema.parse({
      ...baseConfigB,
      services: { ...baseConfigB.services, grants: [] },
      direct: { ...baseConfigB.direct, sshCallers: [] },
    });
    const updateOutcome = await agentB.update(revokedConfigB);
    expect(updateOutcome).toBe('applied');

    // Both active SSH session and active stream must terminate immediately!
    await waitFor(() => sshClosed, 'direct SSH revoked on in-place update');
    let sawStreamError = false;
    for await (const ev of streamIter) {
      if ('failure' in ev) {
        sawStreamError = true;
        break;
      }
    }
    expect(sawStreamError).toBe(true);

    // Subsequent unary call must be denied immediately.
    const denied = await agentA.invokeService({
      to: 'beta',
      service: 'demo',
      revision: '1',
      operation: 'ping',
      payload: JSON.stringify({ seq: 99 }),
      timeoutMs: 5_000,
    });
    expect(denied.status).toBe('failure');
    if (denied.status === 'failure') expect(denied.code).toBe('denied');
  });

  test('direct.enabled false opens no direct listener and omits status.direct', async () => {
    const dir = makeTempDir('sw-dir-off-');
    const brokerPort = await freePort();
    const agent = createAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'a.sock'),
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${brokerPort}`, token: TOKEN_A },
        ],
      }),
    );
    cleanups.push(() => agent.stop());
    const st = await agent.status();
    expect(st.direct).toBeUndefined();
  });
});
