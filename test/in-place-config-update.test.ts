import { describe, expect, spyOn, test } from 'bun:test';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer as createNetServer, type Socket } from 'node:net';
import { join } from 'node:path';
import { createRealtimeClient } from 'stitchkit';
import { createBoundedAdmission } from 'stitchkit/application';
import { bindUnixSocket } from 'stitchkit/files';
import { errnoOf } from 'stitchkit/primitives';
import { createWireClient } from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import type { EventAck } from '../packages/contracts/src/protocol/event.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import type { EventItem } from '../packages/local-client/src/readers.ts';
import { canUpdateBrokerInPlace } from '../packages/runtime/src/broker/config-update.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { startReloaded } from '../packages/runtime/src/cli/reloaded.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { wireLogger } from '../packages/runtime/src/logger.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { canUpdateNodeInPlace } from '../packages/runtime/src/node/config-update.ts';
import { DetachedCommandDrainer } from '../packages/runtime/src/node/detached-commands.ts';
import { topicAllowance } from '../packages/runtime/src/node/event-policy.ts';
import { openLaneEventSubscription } from '../packages/runtime/src/node/lane-event-subscription.ts';
import { ServiceDeclarer } from '../packages/runtime/src/node/service-declarations.ts';
import { TopicDeclarer } from '../packages/runtime/src/node/topic-declarations.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createNetServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      const port = typeof address === 'object' && address !== null ? address.port : 0;
      server.close(() => resolve(port));
    });
  });
}

async function waitUntil(
  check: () => boolean | Promise<boolean>,
  description: string,
  ceilingMs = 10_000,
): Promise<void> {
  const deadline = Date.now() + ceilingMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(20);
  }
  throw new Error(`timed out waiting for: ${description}`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isPidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return errnoOf(error) !== 'ESRCH';
  }
}

async function startFakeSshd(options?: { holdBanner?: () => Promise<void> }) {
  const sockets = new Set<Socket>();
  const server = createNetServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => {});
    const sendBanner = async () => {
      if (options?.holdBanner !== undefined) await options.holdBanner();
      if (socket.destroyed) return;
      socket.write('SSH-2.0-TestSshd\r\n');
      socket.on('data', (chunk) => {
        const bytes = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
        if (!socket.destroyed) socket.write(Buffer.concat([Buffer.from('echo:'), bytes]));
      });
    };
    void sendBanner();
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  const port = typeof address === 'object' && address !== null ? address.port : 0;
  return {
    port,
    close: async () => {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function makeStreamingOwner(
  dir: string,
  serviceName: string,
  options?: {
    holdHeaders?: () => Promise<void>;
    onAbort?: () => void;
  },
) {
  const socketPath = join(dir, `${serviceName}.sock`);
  const descriptorPath = join(dir, `${serviceName}.descriptor.json`);
  const declarationPath = join(dir, `${serviceName}.declaration.json`);
  const descriptor = {
    service: serviceName,
    revision: '1',
    maxInflight: 8,
    operations: [
      {
        id: 'watch',
        path: `/${serviceName}/watch`,
        effect: 'read' as const,
        response: { kind: 'stream' as const, lifetimeMs: 900_000 },
        limits: {
          timeoutMs: 30_000,
          requestBytes: 65_536,
          responseBytes: 1_048_576,
        },
      },
    ],
  };
  writeFileSync(descriptorPath, JSON.stringify(descriptor));
  writeFileSync(
    declarationPath,
    JSON.stringify({
      binding: {
        service: serviceName,
        socketPath,
        endpointPath: '/_stitchwire/service',
        descriptorPath,
        maxInflight: 8,
        limits: {
          timeoutMs: 30_000,
          requestBytes: 65_536,
          responseBytes: 1_048_576,
        },
        streamLimits: { lifetimeMs: 900_000, responseBytes: 1_048_576 },
      },
      callers: [{ caller: 'caller', scope: { kind: 'service-read' } }],
    }),
  );

  const controllers = new Set<ReadableStreamDefaultController<Uint8Array>>();
  const server = bindUnixSocket({ path: socketPath, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      idleTimeout: 0,
      fetch: createServiceIngress({
        descriptor,
        handler: async (request) => {
          if (options?.holdHeaders !== undefined) await options.holdHeaders();
          if (request.signal.aborted) {
            options?.onAbort?.();
            return new Response('aborted', { status: 499 });
          }
          const body = new ReadableStream<Uint8Array>({
            start(controller) {
              controllers.add(controller);
              controller.enqueue(
                new TextEncoder().encode(`{"service":"${serviceName}","n":1}\n`),
              );
              request.signal.addEventListener(
                'abort',
                () => {
                  controllers.delete(controller);
                  options?.onAbort?.();
                  try {
                    controller.close();
                  } catch {
                    // tolerates: stream controller may already be closed on abort
                  }
                },
                { once: true },
              );
            },
            cancel() {
              options?.onAbort?.();
            },
          });
          return new Response(body, {
            status: 200,
            headers: { 'content-type': 'application/x-ndjson' },
          });
        },
      }),
    }),
  );

  return {
    socketPath,
    descriptorPath,
    declarationPath,
    push: (line: string) => {
      const encoded = new TextEncoder().encode(`${line}\n`);
      for (const controller of [...controllers]) {
        try {
          controller.enqueue(encoded);
        } catch {
          controllers.delete(controller);
        }
      }
    },
    close: () => {
      for (const controller of [...controllers]) {
        try {
          controller.close();
        } catch {
          // tolerates: stream controller may already be closed during fixture teardown
        }
      }
      controllers.clear();
      server.stop(true);
    },
  };
}

describe('in-place config update and fast shutdown', () => {
  test('stopping an agent with an open quiet service stream finishes cleanly without waiting on LANE_ACK_TIMEOUT_MS and logs stop phases', async () => {
    const dir = mkdtempSync('/tmp/sw-fast-stop-');
    const tokenWorker = 'w'.repeat(32);
    const tokenCaller = 'c'.repeat(32);
    const port = await freePort();
    const owner = makeStreamingOwner(dir, 'demo.watch');
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port,
        auditPath: join(dir, 'broker.jsonl'),
        nodes: [
          { id: 'worker', tokenSha256s: [sha256(tokenWorker)] },
          { id: 'caller', tokenSha256s: [sha256(tokenCaller)] },
        ],
        serviceGrants: [
          {
            caller: 'caller',
            target: 'worker',
            service: 'demo.watch',
            scope: { kind: 'service-read' },
          },
        ],
      }),
    );

    const stopLogs: Array<{ msg: string; meta?: Record<string, unknown> }> = [];
    const origInfo = wireLogger.info.bind(wireLogger);
    const infoSpy = spyOn(wireLogger, 'info').mockImplementation((msg, meta) => {
      if (msg === '[wire] agent lanes stopped' || msg === '[wire] agent stop complete') {
        stopLogs.push({ msg, meta: isRecord(meta) ? meta : undefined });
      }
      return origInfo(msg, meta);
    });

    const workerSock = join(dir, 'worker.sock');
    const callerSock = join(dir, 'caller.sock');
    const worker = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        serves: true,
        agentSocket: workerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenWorker }],
        services: {
          bindings: [
            {
              service: 'demo.watch',
              socketPath: owner.socketPath,
              endpointPath: '/_stitchwire/service',
              descriptorPath: owner.descriptorPath,
              maxInflight: 8,
              limits: {
                timeoutMs: 30_000,
                requestBytes: 65_536,
                responseBytes: 1_048_576,
              },
              streamLimits: { lifetimeMs: 900_000, responseBytes: 1_048_576 },
            },
          ],
          grants: [
            {
              caller: 'caller',
              target: 'worker',
              service: 'demo.watch',
              scope: { kind: 'service-read' },
            },
          ],
        },
      }),
    );
    const caller = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenCaller }],
      }),
    );

    try {
      const client = createWireClient({ socketPath: callerSock });
      await waitUntil(async () => {
        const st = await client.status();
        return st.connected && st.nodes.some((n) => n.nodeId === 'worker' && n.online);
      }, 'caller sees worker online');

      const stream = client.stream({
        to: 'worker',
        source: {
          kind: 'service',
          service: 'demo.watch',
          operation: 'watch',
          payload: '{}',
        },
      });
      const iter = stream[Symbol.asyncIterator]();
      const first = await iter.next();
      expect(first.done).toBe(false);
      expect(first.value && 'kind' in first.value && first.value.kind).toBe('chunk');

      // Stop must settle well before LANE_ACK_TIMEOUT_MS (5 000 ms); use 2 500 ms ceiling as failure bound.
      const raced = await Promise.race([
        worker.stop().then(() => 'stopped' as const),
        Bun.sleep(2_500).then(() => 'hung-on-ack' as const),
      ]);
      expect(raced).toBe('stopped');

      const lanesLog = stopLogs.find(
        (entry) =>
          entry.msg === '[wire] agent lanes stopped' && entry.meta?.node === 'worker',
      );
      const completeLog = stopLogs.find(
        (entry) =>
          entry.msg === '[wire] agent stop complete' && entry.meta?.node === 'worker',
      );
      expect(lanesLog).toBeDefined();
      expect(completeLog).toBeDefined();
      expect(completeLog?.meta?.outcome).toBe('clean');

      await iter.return?.();
    } finally {
      infoSpy.mockRestore();
      await caller.stop();
      await broker.stop();
      owner.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('removing a descriptor path from services.descriptors updates in place without dropping an open stream of another service', async () => {
    const dir = mkdtempSync('/tmp/sw-desc-inplace-');
    const tokenWorker = 'w'.repeat(32);
    const tokenCaller = 'c'.repeat(32);
    const port = await freePort();
    const alpha = makeStreamingOwner(dir, 'svc.alpha');
    const beta = makeStreamingOwner(dir, 'svc.beta');

    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port,
        auditPath: join(dir, 'broker.jsonl'),
        nodes: [
          { id: 'worker', tokenSha256s: [sha256(tokenWorker)] },
          { id: 'caller', tokenSha256s: [sha256(tokenCaller)] },
        ],
        serviceNamespaces: { worker: ['svc.'] },
      }),
    );

    let workerDisconnects = 0;
    const origInfo = wireLogger.info.bind(wireLogger);
    const infoSpy = spyOn(wireLogger, 'info').mockImplementation((msg, meta) => {
      if (
        msg === '[wire] lane connection changed' &&
        isRecord(meta) &&
        meta.node === 'worker' &&
        meta.connected === false
      ) {
        workerDisconnects += 1;
      }
      return origInfo(msg, meta);
    });

    const workerSock = join(dir, 'worker.sock');
    const callerSock = join(dir, 'caller.sock');
    const baseWorkerConfig = {
      nodeId: 'worker',
      serves: true,
      agentSocket: workerSock,
      brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenWorker }],
      services: {
        bindings: [],
        grants: [],
        namespaces: ['svc.'],
        descriptors: [alpha.declarationPath, beta.declarationPath],
        dropInDir: null,
      },
    };
    const worker = await startAgent(NodeConfigSchema.parse(baseWorkerConfig));
    const caller = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenCaller }],
      }),
    );

    try {
      const client = createWireClient({ socketPath: callerSock });
      await waitUntil(async () => {
        const st = await worker.status();
        return (
          st.connected &&
          st.services.declarations.lanes.some((lane) => lane.accepted === 2)
        );
      }, 'worker declared both svc.alpha and svc.beta');
      await waitUntil(async () => {
        const st = await client.status();
        return st.connected && st.nodes.some((n) => n.nodeId === 'worker' && n.online);
      }, 'caller sees worker');

      // Open streams on both svc.alpha and svc.beta
      const alphaIter = client
        .stream({
          to: 'worker',
          source: {
            kind: 'service',
            service: 'svc.alpha',
            operation: 'watch',
            payload: '{}',
          },
        })
        [Symbol.asyncIterator]();
      const betaIter = client
        .stream({
          to: 'worker',
          source: {
            kind: 'service',
            service: 'svc.beta',
            operation: 'watch',
            payload: '{}',
          },
        })
        [Symbol.asyncIterator]();

      const a1 = await alphaIter.next();
      const b1 = await betaIter.next();
      expect(a1.done).toBe(false);
      expect(b1.done).toBe(false);

      // Remove svc.beta from services.descriptors in place
      const nextConfig = NodeConfigSchema.parse({
        ...baseWorkerConfig,
        services: {
          ...baseWorkerConfig.services,
          descriptors: [alpha.declarationPath],
        },
      });
      const verdict = await worker.update(nextConfig, {
        path: join(dir, 'node.json'),
        sha256: 'updated-sha',
      });
      expect(verdict).toBe('applied');
      expect(workerDisconnects).toBe(0);

      // svc.beta stream must terminate immediately with policy denial
      const bNext = await betaIter.next();
      expect(bNext.done).toBe(false);
      expect(bNext.value && 'kind' in bNext.value && bNext.value.kind).toBe('error');

      // svc.alpha stream must remain open and deliver new chunks untouched
      alpha.push('{"service":"svc.alpha","n":2}');
      const a2 = await alphaIter.next();
      expect(a2.done).toBe(false);
      expect(a2.value && 'kind' in a2.value && a2.value.kind).toBe('chunk');
      expect(workerDisconnects).toBe(0);

      // Verify status reflects updated config digest
      const workerStatus = await worker.status();
      expect(workerStatus.config?.sha256).toBe('updated-sha');

      await alphaIter.return?.();
      await betaIter.return?.();
    } finally {
      infoSpy.mockRestore();
      await caller.stop();
      await worker.stop();
      await broker.stop();
      alpha.close();
      beta.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('new fleet policy on broker preserves unchanged SSH terminal and service stream, and revoking a grant closes them immediately', async () => {
    const dir = mkdtempSync('/tmp/sw-broker-inplace-');
    const tokenTarget = 't'.repeat(32);
    const tokenCaller = 'c'.repeat(32);
    const tokenBystander = 'b'.repeat(32);
    const port = await freePort();
    const sshd = await startFakeSshd();
    const owner = makeStreamingOwner(dir, 'svc.live');

    const baseBrokerInput = {
      host: '127.0.0.1',
      port,
      auditPath: join(dir, 'broker.jsonl'),
      nodes: [
        { id: 'target', tokenSha256s: [sha256(tokenTarget)] },
        { id: 'caller', tokenSha256s: [sha256(tokenCaller)] },
        { id: 'bystander', tokenSha256s: [sha256(tokenBystander)] },
      ],
      sshGrants: [{ caller: 'caller', target: 'target' }],
      serviceGrants: [
        {
          caller: 'caller',
          target: 'target',
          service: 'svc.live',
          scope: { kind: 'service-read' as const },
        },
      ],
    };
    const broker = await startBroker(BrokerConfigSchema.parse(baseBrokerInput));

    let disconnects = 0;
    const origInfo = wireLogger.info.bind(wireLogger);
    const infoSpy = spyOn(wireLogger, 'info').mockImplementation((msg, meta) => {
      if (
        msg === '[wire] lane connection changed' &&
        isRecord(meta) &&
        meta.connected === false
      ) {
        disconnects += 1;
      }
      return origInfo(msg, meta);
    });

    const targetSock = join(dir, 'target.sock');
    const callerSock = join(dir, 'caller.sock');
    const target = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'target',
        serves: true,
        agentSocket: targetSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenTarget }],
        ssh: { enabled: true, port: sshd.port, allowCallers: ['caller'] },
        services: {
          bindings: [
            {
              service: 'svc.live',
              socketPath: owner.socketPath,
              endpointPath: '/_stitchwire/service',
              descriptorPath: owner.descriptorPath,
              maxInflight: 8,
              limits: {
                timeoutMs: 30_000,
                requestBytes: 65_536,
                responseBytes: 1_048_576,
              },
              streamLimits: { lifetimeMs: 900_000, responseBytes: 1_048_576 },
            },
          ],
          grants: [
            {
              caller: 'caller',
              target: 'target',
              service: 'svc.live',
              scope: { kind: 'service-read' },
            },
          ],
        },
      }),
    );
    const caller = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenCaller }],
      }),
    );

    try {
      const client = createWireClient({ socketPath: callerSock });
      await waitUntil(async () => {
        const st = await client.status();
        return st.connected && st.nodes.some((n) => n.nodeId === 'target' && n.online);
      }, 'caller sees target online');

      // Open SSH session + service stream
      const receivedSsh: string[] = [];
      let sshClosedReason: string | null = null;
      const sshOpened = await caller.openSsh(
        { to: 'target', timeoutMs: 5_000 },
        {
          onData: (chunk) => receivedSsh.push(Buffer.from(chunk).toString('utf8')),
          onDrain: () => {},
          onHalfClose: () => {},
          onClose: (reason) => {
            sshClosedReason = reason;
          },
        },
      );
      expect(sshOpened.ok).toBe(true);
      if (!sshOpened.ok) throw new Error('expected ssh open');
      await waitUntil(
        () => receivedSsh.join('').includes('SSH-2.0-TestSshd'),
        'ssh banner',
      );

      const streamIter = client
        .stream({
          to: 'target',
          source: {
            kind: 'service',
            service: 'svc.live',
            operation: 'watch',
            payload: '{}',
          },
        })
        [Symbol.asyncIterator]();
      const s1 = await streamIter.next();
      expect(s1.done).toBe(false);

      // 1) Apply unrelated fleet edition (add bystander grant, keep caller -> target intact)
      const unrelatedEdition = BrokerConfigSchema.parse({
        ...baseBrokerInput,
        sshGrants: [
          { caller: 'caller', target: 'target' },
          { caller: 'bystander', target: 'target' },
        ],
      });
      expect(broker.update(unrelatedEdition, { configSha256: 'ed-2' })).toBe('applied');
      expect(disconnects).toBe(0);

      // Both SSH terminal and service stream stay open and working!
      expect(sshClosedReason).toBeNull();
      expect(sshOpened.session.send(new TextEncoder().encode('ping1'))).toBe(true);
      await waitUntil(
        () => receivedSsh.join('').includes('echo:ping1'),
        'ssh echo after unrelated edition',
      );

      owner.push('{"service":"svc.live","n":2}');
      const s2 = await streamIter.next();
      expect(s2.done).toBe(false);
      expect(s2.value && 'kind' in s2.value && s2.value.kind).toBe('chunk');

      // 2) Revoke caller -> target SSH and service grants on broker in place
      const revokedEdition = BrokerConfigSchema.parse({
        ...baseBrokerInput,
        sshGrants: [],
        serviceGrants: [],
      });
      expect(broker.update(revokedEdition, { configSha256: 'ed-3' })).toBe('applied');
      expect(disconnects).toBe(0);

      // Both SSH session and service stream close immediately with denial
      await waitUntil(() => sshClosedReason !== null, 'ssh closed on revocation');
      expect<string | null>(sshClosedReason).toBe('denied');

      const sEnd = await streamIter.next();
      expect(sEnd.done).toBe(false);
      expect(sEnd.value && 'kind' in sEnd.value && sEnd.value.kind).toBe('error');
      if (sEnd.value && 'kind' in sEnd.value && sEnd.value.kind === 'error') {
        expect(sEnd.value.frame.failure).toBe('denied');
        expect(sEnd.value.frame.refusal).toBe('policy');
      }

      // Changing a static field (port) must return 'restart' without mutating
      const staticChanged = BrokerConfigSchema.parse({
        ...revokedEdition,
        port: port + 1,
      });
      expect(broker.update(staticChanged)).toBe('restart');

      await streamIter.return?.();
    } finally {
      infoSpy.mockRestore();
      await caller.stop();
      await target.stop();
      await broker.stop();
      await sshd.close();
      owner.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('grant revoked mid-open refuses in-flight SSH handshake, in-flight service stream, and in-flight event subscription', async () => {
    const dir = mkdtempSync('/tmp/sw-race-revoke-');
    const tokenTarget = 't'.repeat(32);
    const tokenCaller = 'c'.repeat(32);
    const port = await freePort();

    const sshGate = Promise.withResolvers<void>();
    const sshEntered = Promise.withResolvers<void>();
    const sshd = await startFakeSshd({
      holdBanner: async () => {
        sshEntered.resolve();
        await sshGate.promise;
      },
    });

    const streamGate = Promise.withResolvers<void>();
    const streamEntered = Promise.withResolvers<void>();
    let ownerAborted = false;
    const owner = makeStreamingOwner(dir, 'svc.race', {
      holdHeaders: async () => {
        streamEntered.resolve();
        await streamGate.promise;
      },
      onAbort: () => {
        ownerAborted = true;
      },
    });

    const baseBrokerInput = {
      host: '127.0.0.1',
      port,
      auditPath: join(dir, 'broker.jsonl'),
      nodes: [
        { id: 'target', tokenSha256s: [sha256(tokenTarget)] },
        { id: 'caller', tokenSha256s: [sha256(tokenCaller)] },
      ],
      sshGrants: [{ caller: 'caller', target: 'target' }],
      serviceGrants: [
        {
          caller: 'caller',
          target: 'target',
          service: 'svc.race',
          scope: { kind: 'service-read' as const },
        },
      ],
    };
    const broker = await startBroker(BrokerConfigSchema.parse(baseBrokerInput));

    const targetSock = join(dir, 'target.sock');
    const callerSock = join(dir, 'caller.sock');
    const baseTargetInput = {
      nodeId: 'target',
      serves: true,
      agentSocket: targetSock,
      brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenTarget }],
      ssh: { enabled: true, port: sshd.port, allowCallers: ['caller'] },
      services: {
        bindings: [
          {
            service: 'svc.race',
            socketPath: owner.socketPath,
            endpointPath: '/_stitchwire/service',
            descriptorPath: owner.descriptorPath,
            maxInflight: 8,
            limits: { timeoutMs: 30_000, requestBytes: 65_536, responseBytes: 1_048_576 },
            streamLimits: { lifetimeMs: 900_000, responseBytes: 1_048_576 },
          },
        ],
        grants: [
          {
            caller: 'caller',
            target: 'target',
            service: 'svc.race',
            scope: { kind: 'service-read' as const },
          },
        ],
      },
    };
    const target = await startAgent(NodeConfigSchema.parse(baseTargetInput));
    const caller = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenCaller }],
      }),
    );

    try {
      const client = createWireClient({ socketPath: callerSock });
      await waitUntil(async () => {
        const st = await client.status();
        return st.connected && st.nodes.some((n) => n.nodeId === 'target' && n.online);
      }, 'caller sees target');

      // Race 1: SSH open paused before sshd sends banner -> revoke sshGrants on broker mid-handshake
      const sshPending = caller.openSsh(
        { to: 'target', timeoutMs: 5_000 },
        { onData: () => {}, onDrain: () => {}, onHalfClose: () => {}, onClose: () => {} },
      );
      await sshEntered.promise;
      expect(
        broker.update(BrokerConfigSchema.parse({ ...baseBrokerInput, sshGrants: [] })),
      ).toBe('applied');
      sshGate.resolve();
      const sshResult = await sshPending;
      expect(sshResult.ok).toBe(false);
      if (!sshResult.ok) {
        expect(sshResult.refused.failure).toBe('denied');
        expect(sshResult.refused.refusal).toBe('policy');
      }

      // Race 2: Service stream open paused before owner returns HTTP headers -> revoke grant on target mid-open
      const streamIter = client
        .stream({
          to: 'target',
          source: {
            kind: 'service',
            service: 'svc.race',
            operation: 'watch',
            payload: '{}',
          },
        })
        [Symbol.asyncIterator]();
      const streamFirstPromise = streamIter.next();
      await streamEntered.promise;
      expect(
        await target.update(
          NodeConfigSchema.parse({
            ...baseTargetInput,
            services: { ...baseTargetInput.services, grants: [] },
          }),
        ),
      ).toBe('applied');
      streamGate.resolve();
      const streamFirst = await streamFirstPromise;
      expect(streamFirst.done).toBe(false);
      expect(
        streamFirst.value && 'kind' in streamFirst.value && streamFirst.value.kind,
      ).toBe('error');
      if (
        streamFirst.value &&
        'kind' in streamFirst.value &&
        streamFirst.value.kind === 'error'
      ) {
        expect(streamFirst.value.frame.failure).toBe('denied');
        expect(streamFirst.value.frame.refusal).toBe('policy');
      }
      await waitUntil(() => ownerAborted, 'owner stream cancelled after mid-open revoke');
      await streamIter.return?.();

      // Race 3: Event subscribe ACK returns after subscribe allowance revoked -> denied + unsubscribe emitted
      let allowance = topicAllowance(
        {
          publish: [],
          subscribe: ['alpha.events'],
          namespaces: { publish: [], subscribe: [] },
        },
        'subscribe',
      );
      const pendingSubscribeAcks: Array<(ack: EventAck) => void> = [];
      let unsubscribed = false;
      const slots = createBoundedAdmission({ policy: { global: { maxConcurrent: 4 } } });
      const consumer = openLaneEventSubscription(
        {
          nodeId: 'caller',
          allowance,
          currentAllowance: () => allowance,
          maxBuffered: 16,
        },
        new Map(),
        slots,
        {
          subscribe: (_req, ack) => {
            pendingSubscribeAcks.push(ack);
            return true;
          },
          unsubscribe: (_req, ack) => {
            unsubscribed = true;
            ack();
            return true;
          },
        },
        { topic: 'alpha.events', resume: null, lifecycle: true },
      );
      // Revoke before broker ACK arrives
      allowance = topicAllowance(
        { publish: [], subscribe: [], namespaces: { publish: [], subscribe: [] } },
        'subscribe',
      );
      for (const ack of pendingSubscribeAcks) {
        ack({
          ok: true,
          failure: 'none',
          refusal: 'none',
          retryAfterMs: null,
          transportCause: null,
          detail: '',
        });
      }
      const subEvent = await consumer.next();
      expect(subEvent.done).toBe(false);
      expect(
        subEvent.value && 'failure' in subEvent.value && subEvent.value.failure,
      ).toBe('denied');
      expect(unsubscribed).toBe(true);
    } finally {
      await caller.stop();
      await target.stop();
      await broker.stop();
      await sshd.close();
      owner.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('a long SIGTERM-ignoring command does not block full agent replacement and leaves zero orphan processes on reload or exit', async () => {
    const dir = mkdtempSync('/tmp/sw-detached-cmd-');
    const tokenWorker = 'w'.repeat(32);
    const tokenCaller = 'c'.repeat(32);
    const port = await freePort();
    const pidFile1 = join(dir, 'cmd1.pid');
    const pidFile2 = join(dir, 'cmd2.pid');
    const scriptPath = join(dir, 'ignore-term.js');
    writeFileSync(
      scriptPath,
      [
        'const fs = require("node:fs");',
        'process.on("SIGTERM", () => {});',
        'fs.writeFileSync(process.argv[2], String(process.pid));',
        'setInterval(() => {}, 60000);',
      ].join('\n'),
    );

    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port,
        auditPath: join(dir, 'broker.jsonl'),
        nodes: [
          { id: 'worker', tokenSha256s: [sha256(tokenWorker)] },
          { id: 'caller', tokenSha256s: [sha256(tokenCaller)] },
        ],
        commandGrants: [
          { caller: 'caller', targets: ['worker'], command: 'hold' },
          { caller: 'caller', targets: ['worker'], command: 'ping' },
        ],
      }),
    );

    const drainer = new DetachedCommandDrainer(600);
    const workerSock = join(dir, 'worker.sock');
    const callerSock = join(dir, 'caller.sock');
    const makeWorkerConfig = () =>
      NodeConfigSchema.parse({
        nodeId: 'worker',
        serves: true,
        agentSocket: workerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenWorker }],
        allow: {
          hold: {
            bin: process.execPath,
            argv: [scriptPath],
            callerArgs: { mode: 'append', maxCount: 1, maxBytes: 512 },
            timeoutMs: 30_000,
            cancellation: { mode: 'cooperative', graceMs: 15_000 },
          },
          ping: {
            bin: '/bin/echo',
            argv: ['pong'],
          },
        },
      });

    let worker = await startAgent(makeWorkerConfig(), undefined, undefined, {
      detachedCommands: drainer,
    });
    const caller = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenCaller }],
      }),
    );

    try {
      const client = createWireClient({ socketPath: callerSock });
      await waitUntil(async () => {
        const st = await client.status();
        return st.connected && st.nodes.some((n) => n.nodeId === 'worker' && n.online);
      }, 'caller sees worker');

      // Start SIGTERM-ignoring cooperative command (15 s grace, drainer caps at 600 ms)
      const call1 = caller.call({ to: 'worker', argv: ['hold', pidFile1], stdin: null });
      await waitUntil(() => {
        try {
          return Number.parseInt(readFileSync(pidFile1, 'utf8').trim(), 10) > 0;
        } catch {
          return false;
        }
      }, 'first command wrote pid');
      const pid1 = Number.parseInt(readFileSync(pidFile1, 'utf8').trim(), 10);
      expect(isPidAlive(pid1)).toBe(true);

      // Full replacement: stop old half -> start new half immediately without waiting on SIGKILL grace
      const stopOutcome = await Promise.race([
        worker.stop().then(() => 'stopped' as const),
        Bun.sleep(400).then(() => 'blocked-on-command' as const),
      ]);
      expect(stopOutcome).toBe('stopped');
      expect(drainer.pending).toBe(1);

      worker = await startAgent(makeWorkerConfig(), undefined, undefined, {
        detachedCommands: drainer,
      });
      await waitUntil(async () => {
        const st = await client.status();
        return st.connected && st.nodes.some((n) => n.nodeId === 'worker' && n.online);
      }, 'replacement worker online');

      // New half answers calls right away
      const pong = await caller.call({ to: 'worker', argv: ['ping'], stdin: null });
      expect(pong.code).toBe(0);
      expect(pong.stdout.trim()).toBe('pong');
      await call1;

      // Detached command 1 must be killed by drainer after its grace — zero orphans after reload!
      await waitUntil(
        () => drainer.pending === 0 && !isPidAlive(pid1),
        'pid1 killed by drainer',
      );
      expect(isPidAlive(pid1)).toBe(false);

      // Now verify process exit path: start a second SIGTERM-ignoring command, stop worker, await drainer.drain()
      const call2 = caller.call({ to: 'worker', argv: ['hold', pidFile2], stdin: null });
      await waitUntil(() => {
        try {
          return Number.parseInt(readFileSync(pidFile2, 'utf8').trim(), 10) > 0;
        } catch {
          return false;
        }
      }, 'second command wrote pid');
      const pid2 = Number.parseInt(readFileSync(pidFile2, 'utf8').trim(), 10);
      expect(isPidAlive(pid2)).toBe(true);

      await worker.stop();
      await drainer.drain();
      await call2;
      expect(isPidAlive(pid2)).toBe(false);
    } finally {
      await drainer.drain();
      await caller.stop();
      await worker.stop().catch(() => {
        // tolerates: worker was already stopped in the test body
      });
      await broker.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('unreadable config file keeps the previous running agent intact in startReloaded', async () => {
    const dir = mkdtempSync('/tmp/sw-invalid-reload-');
    const token = 't'.repeat(32);
    const port = await freePort();
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port,
        auditPath: join(dir, 'broker.jsonl'),
        nodes: [{ id: 'worker', tokenSha256s: [sha256(token)] }],
      }),
    );

    const workerSock = join(dir, 'worker.sock');
    const configPath = join(dir, 'node.json');
    const validBytes = JSON.stringify({
      nodeId: 'worker',
      serves: true,
      agentSocket: workerSock,
      brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token }],
    });
    writeFileSync(configPath, validBytes);

    let starts = 0;
    const reloader = await startReloaded({
      what: 'agent',
      path: configPath,
      load: (bytes) =>
        NodeConfigSchema.parse(JSON.parse(new TextDecoder().decode(bytes))),
      start: (config, reload, origin) => {
        starts += 1;
        return startAgent(config, origin, reload);
      },
      update: (handle, config, origin) => handle.update(config, origin),
    });

    try {
      const client = createWireClient({ socketPath: workerSock });
      await waitUntil(
        async () => (await client.status()).connected,
        'initial agent connected',
      );
      expect(starts).toBe(1);

      // Corrupt the config file and trigger reload -> previous agent stays running untouched
      writeFileSync(configPath, '{not-valid-json');
      await reloader.triggerReload();
      expect(starts).toBe(1);
      const st = await client.status();
      expect(st.connected).toBe(true);
      expect(st.nodeId).toBe('worker');
    } finally {
      await reloader.shutdown();
      await broker.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('in-place target SSH allowCallers revocation closes only disallowed caller while preserving allowed caller, and handles mid-banner revoke', async () => {
    const dir = mkdtempSync('/tmp/sw-target-ssh-inplace-');
    const tokenTarget = 't'.repeat(32);
    const tokenAlpha = 'a'.repeat(32);
    const tokenBravo = 'b'.repeat(32);
    const port = await freePort();

    let holdNextBanner: Promise<void> | null = null;
    let onBannerEntered: (() => void) | null = null;
    const sshd = await startFakeSshd({
      holdBanner: async () => {
        if (holdNextBanner !== null) {
          onBannerEntered?.();
          await holdNextBanner;
        }
      },
    });

    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port,
        auditPath: join(dir, 'broker.jsonl'),
        nodes: [
          { id: 'target', tokenSha256s: [sha256(tokenTarget)] },
          { id: 'alpha', tokenSha256s: [sha256(tokenAlpha)] },
          { id: 'bravo', tokenSha256s: [sha256(tokenBravo)] },
        ],
        sshGrants: [
          { caller: 'alpha', target: 'target' },
          { caller: 'bravo', target: 'target' },
        ],
      }),
    );

    const targetSock = join(dir, 'target.sock');
    const alphaSock = join(dir, 'alpha.sock');
    const bravoSock = join(dir, 'bravo.sock');
    const baseTargetInput = {
      nodeId: 'target',
      serves: true,
      agentSocket: targetSock,
      brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenTarget }],
      ssh: { enabled: true, port: sshd.port, allowCallers: ['alpha', 'bravo'] },
    };
    const target = await startAgent(NodeConfigSchema.parse(baseTargetInput));
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        serves: false,
        agentSocket: alphaSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenAlpha }],
      }),
    );
    const bravo = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'bravo',
        serves: false,
        agentSocket: bravoSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenBravo }],
      }),
    );

    try {
      await waitUntil(async () => {
        const stA = await alpha.status();
        const stB = await bravo.status();
        return (
          stA.connected &&
          stB.connected &&
          stA.nodes.some((n) => n.nodeId === 'target' && n.online) &&
          stB.nodes.some((n) => n.nodeId === 'target' && n.online)
        );
      }, 'alpha and bravo see target');

      const alphaBuf: string[] = [];
      let alphaClosed: string | null = null;
      const alphaSsh = await alpha.openSsh(
        { to: 'target', timeoutMs: 5_000 },
        {
          onData: (c) => alphaBuf.push(Buffer.from(c).toString('utf8')),
          onDrain: () => {},
          onHalfClose: () => {},
          onClose: (r) => {
            alphaClosed = r;
          },
        },
      );
      let bravoClosed: string | null = null;
      const bravoSsh = await bravo.openSsh(
        { to: 'target', timeoutMs: 5_000 },
        {
          onData: () => {},
          onDrain: () => {},
          onHalfClose: () => {},
          onClose: (r) => {
            bravoClosed = r;
          },
        },
      );
      expect(alphaSsh.ok).toBe(true);
      expect(bravoSsh.ok).toBe(true);

      // Remove only 'bravo' from target ssh.allowCallers in place
      expect(
        await target.update(
          NodeConfigSchema.parse({
            ...baseTargetInput,
            ssh: { ...baseTargetInput.ssh, allowCallers: ['alpha'] },
          }),
        ),
      ).toBe('applied');

      // Bravo's session closes immediately; alpha's stays open and echoes!
      await waitUntil(() => bravoClosed !== null, 'bravo ssh closed');
      expect<string | null>(bravoClosed).toBe('denied');
      expect(alphaClosed).toBeNull();
      if (alphaSsh.ok) {
        expect(alphaSsh.session.send(new TextEncoder().encode('still-live'))).toBe(true);
        await waitUntil(
          () => alphaBuf.join('').includes('echo:still-live'),
          'alpha still echoes',
        );
      }

      // Race on target: open a second SSH session from alpha while sshd holds banner, then disable ssh on target
      const bannerGate = Promise.withResolvers<void>();
      const bannerEntered = Promise.withResolvers<void>();
      holdNextBanner = bannerGate.promise;
      onBannerEntered = () => bannerEntered.resolve();

      const pendingAlpha2 = alpha.openSsh(
        { to: 'target', timeoutMs: 5_000 },
        { onData: () => {}, onDrain: () => {}, onHalfClose: () => {}, onClose: () => {} },
      );
      await bannerEntered.promise;
      expect(
        await target.update(
          NodeConfigSchema.parse({
            ...baseTargetInput,
            ssh: { ...baseTargetInput.ssh, enabled: false, allowCallers: ['alpha'] },
          }),
        ),
      ).toBe('applied');
      bannerGate.resolve();

      const alpha2Res = await pendingAlpha2;
      expect(alpha2Res.ok).toBe(false);
      if (!alpha2Res.ok) {
        expect(alpha2Res.refused.failure).toBe('denied');
        expect(alpha2Res.refused.refusal).toBe('policy');
      }
      await waitUntil(
        () => alphaClosed === 'denied',
        'first alpha ssh closed when ssh disabled',
      );
    } finally {
      await alpha.stop();
      await bravo.stop();
      await target.stop();
      await broker.stop();
      await sshd.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('broker in-place topic and zone updates keep unaffected subscriptions live and revoke disallowed ones immediately', async () => {
    const dir = mkdtempSync('/tmp/sw-event-inplace-');
    const tokenPub = 'p'.repeat(32);
    const tokenSub = 's'.repeat(32);
    const port = await freePort();

    const baseBrokerInput = {
      host: '127.0.0.1',
      port,
      auditPath: join(dir, 'broker.jsonl'),
      nodes: [
        { id: 'pub', tokenSha256s: [sha256(tokenPub)], zone: 'inner' as const },
        { id: 'sub', tokenSha256s: [sha256(tokenSub)], zone: 'inner' as const },
      ],
      capabilities: {
        pub: [{ operation: 'publish' as const, targets: ['pub'] }],
        sub: [{ operation: 'subscribe' as const, targets: ['pub'] }],
      },
      topics: {
        'keep.topic': {
          producer: 'pub',
          subscribers: ['sub'],
          delivery: 'ordered' as const,
        },
        'drop.topic': {
          producer: 'pub',
          subscribers: ['sub'],
          delivery: 'ordered' as const,
        },
      },
    };
    const broker = await startBroker(BrokerConfigSchema.parse(baseBrokerInput));
    const pubSock = join(dir, 'pub.sock');
    const subSock = join(dir, 'sub.sock');
    const pub = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'pub',
        serves: true,
        agentSocket: pubSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenPub }],
        events: { publish: ['keep.topic', 'drop.topic'], subscribe: [] },
      }),
    );
    const sub = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'sub',
        serves: false,
        agentSocket: subSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenSub }],
        events: { publish: [], subscribe: ['keep.topic', 'drop.topic'] },
      }),
    );

    try {
      const pubClient = createWireClient({ socketPath: pubSock });
      const subClient = createWireClient({ socketPath: subSock });
      await waitUntil(async () => {
        const s1 = await pubClient.status();
        const s2 = await subClient.status();
        return s1.connected && s2.connected;
      }, 'pub and sub connected');

      const keepIter = subClient
        .subscribe({ topic: 'keep.topic', lifecycle: true })
        [Symbol.asyncIterator]();
      const dropIter = subClient
        .subscribe({ topic: 'drop.topic', lifecycle: true })
        [Symbol.asyncIterator]();
      const waitReady = async (iter: AsyncIterator<EventItem>) => {
        for (let i = 0; i < 10; i++) {
          const next = await iter.next();
          if (
            !next.done &&
            next.value.kind === 'subscription' &&
            next.value.frame.subscriptionState === 'ready'
          ) {
            return;
          }
        }
        throw new Error('subscription never became ready');
      };
      await waitReady(keepIter);
      await waitReady(dropIter);

      // Remove drop.topic on broker in place while keeping keep.topic intact
      const nextBroker = BrokerConfigSchema.parse({
        ...baseBrokerInput,
        topics: {
          'keep.topic': {
            producer: 'pub',
            subscribers: ['sub'],
            delivery: 'ordered' as const,
          },
        },
      });
      expect(broker.update(nextBroker)).toBe('applied');

      const nextError = async (iter: AsyncIterator<EventItem>) => {
        for (let i = 0; i < 10; i++) {
          const next = await iter.next();
          if (next.done) throw new Error('subscription ended before error frame');
          if (next.value.kind === 'error') return next.value.frame;
        }
        throw new Error('did not receive error frame');
      };

      // drop.topic must fail immediately with policy denial
      const dropErr = await nextError(dropIter);
      expect(dropErr.failure).toBe('denied');
      expect(dropErr.refusal).toBe('policy');

      // keep.topic still receives published events without reconnecting
      const bootId = crypto.randomUUID();
      const ack = await pubClient.publish({
        topic: 'keep.topic',
        bootId,
        seq: 0,
        data: JSON.stringify({ hello: 'world' }),
      });
      expect(ack.ok).toBe(true);
      const keepEvt = await keepIter.next();
      expect(keepEvt.done).toBe(false);
      expect(keepEvt.value?.kind).toBe('event');

      // Flip sub's zone from inner -> outer on broker in place -> keep.topic subscription closes immediately
      const outerBroker = BrokerConfigSchema.parse({
        ...nextBroker,
        nodes: [
          { id: 'pub', tokenSha256s: [sha256(tokenPub)], zone: 'inner' as const },
          { id: 'sub', tokenSha256s: [sha256(tokenSub)], zone: 'outer' as const },
        ],
        capabilities: {
          pub: [{ operation: 'publish' as const, targets: ['pub'] }],
        },
        topics: {
          'keep.topic': {
            producer: 'pub',
            subscribers: ['pub'],
            delivery: 'ordered' as const,
          },
        },
      });
      expect(broker.update(outerBroker)).toBe('applied');
      const keepErr = await nextError(keepIter);
      expect(keepErr.failure).toBe('denied');
      expect(keepErr.refusal).toBe('policy');

      await keepIter.return?.();
      await dropIter.return?.();
    } finally {
      await sub.stop();
      await pub.stop();
      await broker.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('startReloaded applies compatible broker.json and node.json edits in place with zero restarts or disconnects', async () => {
    const dir = mkdtempSync('/tmp/sw-reloaded-inplace-');
    const tokenOwner = 'o'.repeat(32);
    const tokenCaller = 'c'.repeat(32);
    const port = await freePort();
    const sshd = await startFakeSshd();
    const alphaSvc = makeStreamingOwner(dir, 'demo.alpha');
    const betaSvc = makeStreamingOwner(dir, 'demo.beta');

    const brokerPath = join(dir, 'broker.json');
    const brokerBase = {
      host: '127.0.0.1',
      port,
      auditPath: join(dir, 'broker.jsonl'),
      nodes: [
        { id: 'owner', tokenSha256s: [sha256(tokenOwner)] },
        { id: 'caller', tokenSha256s: [sha256(tokenCaller)] },
      ],
      serviceNamespaces: { owner: ['demo.'] },
      serviceGrants: [
        {
          caller: 'caller',
          target: 'owner',
          service: 'demo.alpha',
          scope: { kind: 'service-read' },
        },
        {
          caller: 'caller',
          target: 'owner',
          service: 'demo.beta',
          scope: { kind: 'service-read' },
        },
      ],
      sshGrants: [{ caller: 'caller', target: 'owner' }],
    };
    writeFileSync(brokerPath, JSON.stringify(brokerBase));

    let brokerStarts = 0;
    const brokerReloader = await startReloaded({
      what: 'broker',
      path: brokerPath,
      load: (bytes) =>
        BrokerConfigSchema.parse(JSON.parse(new TextDecoder().decode(bytes))),
      start: (config, reload, { sha256: digest }) => {
        brokerStarts += 1;
        return startBroker(config, {
          configPath: brokerPath,
          reload,
          configSha256: digest,
        });
      },
      update: (handle, config, { sha256: digest }) =>
        handle.update(config, { configSha256: digest }),
    });

    const ownerSock = join(dir, 'owner.sock');
    const ownerPath = join(dir, 'owner.json');
    const ownerBase = {
      nodeId: 'owner',
      serves: true,
      agentSocket: ownerSock,
      brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenOwner }],
      services: {
        bindings: [],
        grants: [],
        namespaces: ['demo.'],
        descriptors: [alphaSvc.declarationPath, betaSvc.declarationPath],
        dropInDir: null,
      },
      ssh: { enabled: true, port: sshd.port, allowCallers: ['caller'] },
    };
    writeFileSync(ownerPath, JSON.stringify(ownerBase));

    let ownerStarts = 0;
    const ownerReloader = await startReloaded({
      what: 'agent',
      path: ownerPath,
      load: (bytes) =>
        NodeConfigSchema.parse(JSON.parse(new TextDecoder().decode(bytes))),
      start: (config, reload, origin) => {
        ownerStarts += 1;
        return startAgent(config, origin, reload);
      },
      update: (handle, config, origin) => handle.update(config, origin),
    });

    const callerSock = join(dir, 'caller.sock');
    const caller = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenCaller }],
      }),
    );

    try {
      const ownerClient = createWireClient({ socketPath: ownerSock });
      const callerClient = createWireClient({ socketPath: callerSock });
      await waitUntil(async () => {
        const st = await callerClient.status();
        const ownerSt = await ownerClient.status();
        return (
          st.connected &&
          ownerSt.connected &&
          st.nodes.some((n) => n.nodeId === 'owner' && n.online) &&
          ownerSt.services.declarations.descriptors.some(
            (d) => d.service === 'demo.alpha' && d.state === 'loaded',
          ) &&
          ownerSt.services.declarations.descriptors.some(
            (d) => d.service === 'demo.beta' && d.state === 'loaded',
          )
        );
      }, 'initial reloader topology ready');

      const alphaIter = callerClient
        .stream({
          to: 'owner',
          source: {
            kind: 'service',
            service: 'demo.alpha',
            operation: 'watch',
            payload: '{}',
          },
        })
        [Symbol.asyncIterator]();
      const alphaFirst = await alphaIter.next();
      expect(alphaFirst.done).toBe(false);
      expect(
        alphaFirst.value && 'kind' in alphaFirst.value && alphaFirst.value.kind,
      ).toBe('chunk');

      const betaIter = callerClient
        .stream({
          to: 'owner',
          source: {
            kind: 'service',
            service: 'demo.beta',
            operation: 'watch',
            payload: '{}',
          },
        })
        [Symbol.asyncIterator]();
      const betaFirst = await betaIter.next();
      expect(betaFirst.done).toBe(false);
      expect(betaFirst.value && 'kind' in betaFirst.value && betaFirst.value.kind).toBe(
        'chunk',
      );

      const sshChunks: string[] = [];
      let sshClosed: string | null = null;
      const sshOpen = await caller.openSsh(
        { to: 'owner', timeoutMs: 5_000 },
        {
          onData: (c) => sshChunks.push(Buffer.from(c).toString('utf8')),
          onDrain: () => {},
          onHalfClose: () => {},
          onClose: (reason) => {
            sshClosed = reason;
          },
        },
      );
      expect(sshOpen.ok).toBe(true);
      if (!sshOpen.ok) throw new Error('expected SSH open');
      const sshSession = sshOpen.session;
      await waitUntil(
        () => sshChunks.join('').includes('SSH-2.0-TestSshd'),
        'reloaded SSH banner',
      );

      // 1. Edit node.json to remove demo.beta descriptor -> applied in place, demo.alpha + SSH stay up
      const ownerBytes2 = JSON.stringify({
        ...ownerBase,
        services: {
          ...ownerBase.services,
          descriptors: [alphaSvc.declarationPath],
        },
      });
      writeFileSync(ownerPath, ownerBytes2);
      await ownerReloader.triggerReload();
      expect(ownerStarts).toBe(1);
      expect(ownerReloader.status().reloads).toBe(1);
      const ownerSt2 = await ownerClient.status();
      expect(ownerSt2.config?.sha256).toBe(sha256(ownerBytes2));
      expect(ownerSt2.services.declarations.descriptors.map((d) => d.service)).toEqual([
        'demo.alpha',
      ]);

      // beta stream terminated immediately with policy refusal
      const betaEnd = await betaIter.next();
      expect(betaEnd.done).toBe(false);
      expect(betaEnd.value?.kind).toBe('error');

      // alpha stream and SSH continue without interruption
      alphaSvc.push('after-node-reload\n');
      const alphaChunk = await alphaIter.next();
      expect(alphaChunk.done).toBe(false);
      expect(alphaChunk.value?.kind).toBe('chunk');
      if (alphaChunk.value?.kind === 'chunk') {
        expect(new TextDecoder().decode(alphaChunk.value.data)).toContain(
          'after-node-reload',
        );
      }
      expect(sshClosed).toBeNull();

      // 2. Edit broker.json to revoke demo.alpha (clear both static grants and namespace) while keeping SSH grant
      const brokerBytes2 = JSON.stringify({
        ...brokerBase,
        serviceGrants: [],
        serviceNamespaces: {},
      });
      writeFileSync(brokerPath, brokerBytes2);
      await brokerReloader.triggerReload();
      expect(brokerStarts).toBe(1);
      expect(brokerReloader.status().reloads).toBe(1);

      const healthRes = await fetch(`http://127.0.0.1:${port}/health`);
      const healthRaw: unknown = await healthRes.json();
      expect(isRecord(healthRaw) ? healthRaw.configSha256 : null).toBe(
        sha256(brokerBytes2),
      );

      // alpha stream is revoked immediately by broker in-place update
      const alphaEnd = await alphaIter.next();
      expect(alphaEnd.done).toBe(false);
      expect(alphaEnd.value?.kind).toBe('error');

      // SSH session still works without any disconnect
      expect(sshClosed).toBeNull();
      sshSession.send(Buffer.from('still-alive\n'));
      await waitUntil(
        () => sshChunks.join('').includes('echo:still-alive'),
        'SSH survives broker reload',
      );
      sshSession.close('caller-closed');
      await alphaIter.return?.();
      await betaIter.return?.();
    } finally {
      await caller.stop();
      await ownerReloader.shutdown();
      await brokerReloader.shutdown();
      alphaSvc.close();
      betaSvc.close();
      await sshd.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('startReloaded replaces the handle on static field change and mid-update error without stalling on SIGTERM-ignoring commands', async () => {
    const dir = mkdtempSync('/tmp/sw-reloaded-restart-');
    const tokenWorker = 'w'.repeat(32);
    const tokenCaller = 'c'.repeat(32);
    const port = await freePort();
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port,
        auditPath: join(dir, 'broker.jsonl'),
        nodes: [
          { id: 'worker', tokenSha256s: [sha256(tokenWorker)] },
          { id: 'caller', tokenSha256s: [sha256(tokenCaller)] },
        ],
        commandGrants: [{ caller: 'caller', targets: ['worker'], command: 'stubborn' }],
      }),
    );

    const pidFile = join(dir, 'stubborn.pid');
    const scriptPath = join(dir, 'stubborn.mjs');
    writeFileSync(
      scriptPath,
      [
        'import { writeFileSync } from "node:fs";',
        'process.on("SIGTERM", () => {});',
        `writeFileSync(${JSON.stringify(pidFile)}, String(process.pid));`,
        'setInterval(() => {}, 1000);',
      ].join('\n'),
    );

    const workerSock = join(dir, 'worker.sock');
    const workerPath = join(dir, 'worker.json');
    const workerBase = {
      nodeId: 'worker',
      serves: true,
      agentSocket: workerSock,
      brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenWorker }],
      allow: {
        stubborn: {
          bin: process.execPath,
          argv: [scriptPath],
          callerArgs: { mode: 'none' as const },
        },
      },
    };
    writeFileSync(workerPath, JSON.stringify(workerBase));

    const drainer = new DetachedCommandDrainer(600);
    let starts = 0;
    let forceUpdateThrow = false;
    const errors = spyOn(console, 'error').mockImplementation(() => {});
    const workerReloader = await startReloaded({
      what: 'agent',
      path: workerPath,
      load: (bytes) =>
        NodeConfigSchema.parse(JSON.parse(new TextDecoder().decode(bytes))),
      start: (config, reload, origin) => {
        starts += 1;
        return startAgent(config, origin, reload, { detachedCommands: drainer });
      },
      update: (handle, config, origin) => {
        if (forceUpdateThrow) {
          forceUpdateThrow = false;
          throw new Error('simulated mid-commit fault');
        }
        return handle.update(config, origin);
      },
    });

    const caller = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: join(dir, 'caller.sock'),
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenCaller }],
      }),
    );

    try {
      await waitUntil(async () => {
        const st = await caller.status();
        return st.connected && st.nodes.some((n) => n.nodeId === 'worker' && n.online);
      }, 'caller sees worker');

      // Start SIGTERM-ignoring command
      const callPromise = caller.call({
        to: 'worker',
        argv: ['stubborn'],
        stdin: null,
        timeoutMs: 30_000,
      });
      await waitUntil(() => existsSync(pidFile), 'stubborn child started');
      const stubbornPid = Number(readFileSync(pidFile, 'utf8').trim());
      expect(isPidAlive(stubbornPid)).toBe(true);

      // 1. Static field change (`allow`) returns 'restart' before mutation -> full replacement
      // returns quickly while DetachedCommandDrainer holds the SIGTERM-ignoring command.
      writeFileSync(
        workerPath,
        JSON.stringify({
          ...workerBase,
          allow: {
            ...workerBase.allow,
            echo: { bin: '/bin/echo', argv: ['ok'], callerArgs: { mode: 'none' } },
          },
        }),
      );
      await workerReloader.triggerReload();
      expect(starts).toBe(2);
      expect(drainer.pending).toBeGreaterThanOrEqual(1);

      // New half is immediately serving on agent.sock while old child awaits SIGKILL grace
      const workerClient = createWireClient({ socketPath: workerSock });
      await waitUntil(
        async () => (await workerClient.status()).connected,
        'restarted worker connected',
      );
      await callPromise;
      await drainer.drain();
      expect(isPidAlive(stubbornPid)).toBe(false);

      // 2. Mid-update error triggers automatic full replacement by startConfigReloader
      forceUpdateThrow = true;
      writeFileSync(
        workerPath,
        JSON.stringify({
          ...workerBase,
          defaultTimeoutMs: 45_000,
        }),
      );
      await workerReloader.triggerReload();
      expect(starts).toBe(3);
      await waitUntil(
        async () => (await workerClient.status()).connected,
        'recovered worker connected after update throw',
      );
    } finally {
      errors.mockRestore();
      await workerReloader.shutdown();
      await drainer.drain();
      await caller.stop();
      await broker.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('in-flight ServiceDeclarer and TopicDeclarer refresh never overwrites a concurrent in-place commitConfigUpdate', async () => {
    const dir = mkdtempSync('/tmp/sw-declarer-epoch-');
    const owner = makeStreamingOwner(dir, 'demo.watch');
    const topicPath = join(dir, 'topic.json');
    writeFileSync(
      topicPath,
      JSON.stringify({ topics: { 'demo.tick': { delivery: 'ordered' } } }),
    );
    try {
      const servedCounts: number[] = [];
      const serviceDeclarer = new ServiceDeclarer(
        'worker',
        {
          bindings: [],
          grants: [],
          namespaces: ['demo.'],
          descriptors: [owner.declarationPath],
        },
        (policy) => servedCounts.push(policy.bindings.length),
      );
      const topicDeclarer = new TopicDeclarer('worker', {
        descriptors: [topicPath],
        namespaces: { publish: ['demo.'] },
        publish: [],
      });

      // Start async refresh() (yields inside files.readChanged), then immediately commit an empty
      // descriptor list synchronously before refresh() resumes.
      const svcRefresh = serviceDeclarer.refresh();
      const topicRefresh = topicDeclarer.refresh();

      const emptySvcPlan = serviceDeclarer.prepareConfigUpdate(
        { bindings: [], grants: [], namespaces: ['demo.'], descriptors: [] },
        undefined,
      );
      serviceDeclarer.commitConfigUpdate(emptySvcPlan);

      const emptyTopicPlan = topicDeclarer.prepareConfigUpdate(
        { descriptors: [], namespaces: { publish: ['demo.'] }, publish: [] },
        undefined,
      );
      topicDeclarer.commitConfigUpdate(emptyTopicPlan);

      await Promise.all([svcRefresh, topicRefresh]);

      // Neither stale refresh may resurrect the removed descriptor or re-serve old bindings.
      expect(serviceDeclarer.snapshot().descriptors).toEqual([]);
      expect(servedCounts).toEqual([0]);
      expect(topicDeclarer.snapshot().descriptors).toEqual([]);
    } finally {
      owner.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('unknown or future fields on node, ssh, broker or roster force full restart instead of silent in-place apply', () => {
    const baseNode = NodeConfigSchema.parse({
      nodeId: 'alpha',
      serves: true,
      agentSocket: '/tmp/alpha.sock',
      brokers: [{ id: 'b1', url: 'http://127.0.0.1:1', token: 't'.repeat(40) }],
    });
    const baseBroker = BrokerConfigSchema.parse({
      host: '127.0.0.1',
      port: 1234,
      nodes: [{ id: 'alpha', tokenSha256s: ['a'.repeat(64)] }],
    });

    // Positive controls: known live fields apply in place.
    expect(
      canUpdateNodeInPlace(
        baseNode,
        { ...baseNode, defaultTimeoutMs: 45_000 },
        99,
        false,
      ),
    ).toBe(true);
    expect(
      canUpdateNodeInPlace(
        baseNode,
        { ...baseNode, ssh: { ...baseNode.ssh, enabled: true } },
        99,
        false,
      ),
    ).toBe(true);
    const firstNode = baseBroker.nodes[0];
    if (firstNode === undefined) throw new Error('expected first node');
    expect(
      canUpdateBrokerInPlace(baseBroker, {
        ...baseBroker,
        serviceNamespaces: { alpha: ['demo.'] },
        nodes: [{ ...firstNode, zone: 'outer' as const, note: 'changed' }],
      }),
    ).toBe(true);

    // Negative controls: any unrecognised future field forces full restart.
    const futureNode = Object.assign({}, baseNode, { futureLimit: 1 });
    const futureSshNode = {
      ...baseNode,
      ssh: Object.assign({}, baseNode.ssh, { futureLimit: 1 }),
    };
    const futureServicesNode = {
      ...baseNode,
      services: Object.assign({}, baseNode.services, { futureLimit: 1 }),
    };
    const futureEventsNode = {
      ...baseNode,
      events: Object.assign({}, baseNode.events, { futureLimit: 1 }),
    };
    const futureEventNamespacesNode = {
      ...baseNode,
      events: {
        ...baseNode.events,
        namespaces: Object.assign({}, baseNode.events.namespaces, { futureLimit: 1 }),
      },
    };
    const futureBroker = Object.assign({}, baseBroker, { futureLimit: 1 });
    const futureRosterBroker = {
      ...baseBroker,
      nodes: [Object.assign({}, firstNode, { future: 1 })],
    };

    expect(canUpdateNodeInPlace(baseNode, futureNode, 99, false)).toBe(false);
    expect(canUpdateNodeInPlace(baseNode, futureSshNode, 99, false)).toBe(false);
    expect(canUpdateNodeInPlace(baseNode, futureServicesNode, 99, false)).toBe(false);
    expect(canUpdateNodeInPlace(baseNode, futureEventsNode, 99, false)).toBe(false);
    expect(canUpdateNodeInPlace(baseNode, futureEventNamespacesNode, 99, false)).toBe(
      false,
    );
    expect(canUpdateBrokerInPlace(baseBroker, futureBroker)).toBe(false);
    expect(canUpdateBrokerInPlace(baseBroker, futureRosterBroker)).toBe(false);
  });

  test('previously refused service and topic declarations activate and update node status on in-place broker namespace grant, revoke and restore, including protocol-1 peers', async () => {
    const dir = mkdtempSync('/tmp/sw-redeclare-inplace-');
    const tokenOwner = 'o'.repeat(40);
    const tokenCaller = 'c'.repeat(40);
    const tokenLegacy = 'l'.repeat(40);
    const port = await freePort();
    const alphaSvc = makeStreamingOwner(dir, 'demo.alpha');
    const topicPath = join(dir, 'topic.json');
    writeFileSync(
      topicPath,
      JSON.stringify({ topics: { 'demo.tick': { delivery: 'ordered' } } }),
    );

    const baseBrokerInput = {
      host: '127.0.0.1',
      port,
      auditPath: join(dir, 'broker.jsonl'),
      nodes: [
        { id: 'owner', tokenSha256s: [sha256(tokenOwner)] },
        { id: 'caller', tokenSha256s: [sha256(tokenCaller)] },
        { id: 'legacy', tokenSha256s: [sha256(tokenLegacy)] },
      ],
      capabilities: {
        owner: [{ operation: 'publish' as const, targets: ['owner'] }],
        caller: [{ operation: 'subscribe' as const, targets: ['owner'] }],
      },
    };
    const broker = await startBroker(BrokerConfigSchema.parse(baseBrokerInput));

    const ownerSock = join(dir, 'owner.sock');
    const callerSock = join(dir, 'caller.sock');
    const owner = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'owner',
        serves: true,
        agentSocket: ownerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenOwner }],
        services: {
          bindings: [],
          grants: [],
          namespaces: ['demo.'],
          descriptors: [alphaSvc.declarationPath],
          dropInDir: null,
        },
        events: {
          publish: [],
          subscribe: [],
          namespaces: { publish: ['demo.'], subscribe: [] },
          descriptors: [topicPath],
          dropInDir: null,
        },
      }),
    );
    const caller = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokenCaller }],
        events: {
          publish: [],
          subscribe: [],
          namespaces: { publish: [], subscribe: ['demo.'] },
          descriptors: [],
          dropInDir: null,
        },
      }),
    );

    // Protocol-1 (0.70.0) node declaring a service before its namespace exists on the broker.
    const legacyClient = createRealtimeClient(wireContract, {
      peers: { client: loadLanePeer },
      url: `http://127.0.0.1:${port}`,
      auth: () => ({
        nodeId: 'legacy',
        token: tokenLegacy,
        serves: true,
        version: '0.70.0',
        protocolVersion: 1,
      }),
      withCredentials: false,
      transports: ['websocket'],
    });
    let legacyAckPushes = 0;
    legacyClient.on('service:declare-ack', () => {
      legacyAckPushes += 1;
    });
    let legacyStreamInvoked = false;
    legacyClient.on('stream:invoke', (invoke) => {
      legacyStreamInvoked = invoke.open.source.kind === 'service';
      legacyClient.emit(
        'stream:end',
        {
          streamId: invoke.open.streamId,
          from: 'legacy',
          lastSeq: -1,
          code: 0,
          reason: 'completed',
          cursor: null,
        },
        () => {},
      );
    });
    legacyClient.connect();

    try {
      const ownerClient = createWireClient({ socketPath: ownerSock });
      const callerClient = createWireClient({ socketPath: callerSock });

      await waitUntil(async () => {
        const ownerSt = await ownerClient.status();
        const callerSt = await callerClient.status();
        const svcLane = ownerSt.services.declarations.lanes.find((l) => l.lane === 'b1');
        const evtLane = ownerSt.events.declarations.lanes.find((l) => l.lane === 'b1');
        return (
          legacyClient.connected &&
          callerSt.connected &&
          callerSt.nodes.some((n) => n.nodeId === 'owner' && n.online) &&
          callerSt.nodes.some((n) => n.nodeId === 'legacy' && n.online) &&
          svcLane !== undefined &&
          svcLane.accepted === 0 &&
          svcLane.refused.length === 1 &&
          evtLane !== undefined &&
          evtLane.accepted === 0 &&
          evtLane.refused.length === 1
        );
      }, 'initial refused declarations recorded on owner');

      // Legacy protocol-1 peer declares a service and receives initial refusal.
      const legacyDeclAck = await legacyClient.request(
        'service:declare',
        {
          target: 'legacy',
          grants: [
            {
              caller: 'caller',
              target: 'legacy',
              service: 'demo.legacy',
              scope: { kind: 'service-read' },
            },
          ],
        },
        { timeoutMs: 5_000 },
      );
      expect(legacyDeclAck.accepted).toBe(0);
      expect(legacyDeclAck.refused).toHaveLength(1);

      // Before namespace grant: caller stream to owner is denied.
      const deniedIter = callerClient
        .stream({
          to: 'owner',
          source: {
            kind: 'service',
            service: 'demo.alpha',
            operation: 'watch',
            payload: '{}',
          },
        })
        [Symbol.asyncIterator]();
      const deniedFirst = await deniedIter.next();
      expect(deniedFirst.done).toBe(false);
      expect(deniedFirst.value?.kind).toBe('error');

      // 1. Grant namespaces on broker in place (zero reconnects on owner or legacy).
      const grantedBroker = BrokerConfigSchema.parse({
        ...baseBrokerInput,
        serviceNamespaces: { owner: ['demo.'], legacy: ['demo.'] },
        topicNamespaces: {
          'demo.': { producer: 'owner', subscribers: ['caller'], maxTopics: 4 },
        },
      });
      expect(broker.update(grantedBroker)).toBe('applied');

      // Owner status immediately reflects accepted verdicts for both services and topics.
      await waitUntil(async () => {
        const st = await ownerClient.status();
        const svcLane = st.services.declarations.lanes.find((l) => l.lane === 'b1');
        const evtLane = st.events.declarations.lanes.find((l) => l.lane === 'b1');
        return (
          svcLane?.accepted === 1 &&
          svcLane.refused.length === 0 &&
          evtLane?.accepted === 1 &&
          evtLane.refused.length === 0
        );
      }, 'owner status flips from refused to accepted without reconnect');

      // Caller opens demo.alpha stream immediately.
      const liveIter = callerClient
        .stream({
          to: 'owner',
          source: {
            kind: 'service',
            service: 'demo.alpha',
            operation: 'watch',
            payload: '{}',
          },
        })
        [Symbol.asyncIterator]();
      const liveFirst = await liveIter.next();
      expect(liveFirst.done).toBe(false);
      expect(liveFirst.value?.kind).toBe('chunk');

      // Caller also reaches protocol-1 legacy node without legacy reconnecting, and legacy received no protocol-2 push.
      const legacyIter = callerClient
        .stream({
          to: 'legacy',
          source: {
            kind: 'service',
            service: 'demo.legacy',
            operation: 'watch',
            payload: '{}',
          },
        })
        [Symbol.asyncIterator]();
      const legacyEnd = await legacyIter.next();
      expect(legacyEnd.done).toBe(false);
      expect(legacyEnd.value).toMatchObject({ kind: 'end' });
      expect(legacyStreamInvoked).toBe(true);
      expect(legacyAckPushes).toBe(0);

      // Owner can publish on demo.tick now that broker re-admitted its raw topic declaration.
      const pubAck = await ownerClient.publish({
        topic: 'demo.tick',
        bootId: crypto.randomUUID(),
        seq: 0,
        data: JSON.stringify({ n: 1 }),
      });
      expect(pubAck.ok).toBe(true);

      // 2. Revoke namespaces in place -> open stream closes AND owner status flips back to refused.
      expect(broker.update(BrokerConfigSchema.parse(baseBrokerInput))).toBe('applied');
      const revokedEnd = await liveIter.next();
      expect(revokedEnd.done).toBe(false);
      expect(revokedEnd.value?.kind).toBe('error');

      await waitUntil(async () => {
        const st = await ownerClient.status();
        const svcLane = st.services.declarations.lanes.find((l) => l.lane === 'b1');
        const evtLane = st.events.declarations.lanes.find((l) => l.lane === 'b1');
        return (
          svcLane?.accepted === 0 &&
          svcLane.refused.length === 1 &&
          evtLane?.accepted === 0 &&
          evtLane.refused.length === 1
        );
      }, 'owner status flips back to refused after broker revocation');

      // 3. Restore namespaces in place -> demo.alpha activates again and status returns to accepted.
      expect(broker.update(grantedBroker)).toBe('applied');
      await waitUntil(async () => {
        const st = await ownerClient.status();
        const svcLane = st.services.declarations.lanes.find((l) => l.lane === 'b1');
        return svcLane?.accepted === 1 && svcLane.refused.length === 0;
      }, 'owner status returns to accepted after namespace restore');

      const restoredIter = callerClient
        .stream({
          to: 'owner',
          source: {
            kind: 'service',
            service: 'demo.alpha',
            operation: 'watch',
            payload: '{}',
          },
        })
        [Symbol.asyncIterator]();
      const restoredFirst = await restoredIter.next();
      expect(restoredFirst.done).toBe(false);
      expect(restoredFirst.value?.kind).toBe('chunk');

      await restoredIter.return?.();
      await liveIter.return?.();
      await deniedIter.return?.();
      await legacyIter.return?.();
    } finally {
      legacyClient.disconnect();
      await caller.stop();
      await owner.stop();
      await broker.stop();
      alphaSvc.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
