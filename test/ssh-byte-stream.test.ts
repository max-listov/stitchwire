import { afterEach, describe, expect, test } from 'bun:test';
import { randomBytes } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import {
  connect as connectUnix,
  createServer as createTcpServer,
  type Server as TcpServer,
  type Socket as TcpSocket,
} from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createRealtimeClient } from 'stitchkit';
import { serveNode } from 'stitchkit/node';
import { z } from 'zod';
import {
  type FleetManifest,
  FleetManifestSchema,
} from '../packages/contracts/src/fleet/manifest.ts';
import { nowIso } from '../packages/contracts/src/protocol/identity.ts';
import { WIRE_PROTOCOL_VERSION } from '../packages/contracts/src/protocol/protocol-version.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { SshRouter, type SshSink } from '../packages/runtime/src/broker/ssh.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { loadBrokerConfig, sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { buildBundle } from '../packages/runtime/src/fleet/bundle.ts';
import {
  applyBrokerTables,
  applyNodeTables,
  nodeTables,
} from '../packages/runtime/src/fleet/projection.ts';
import { generateSigningKey } from '../packages/runtime/src/fleet/signature.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { SshCallerManager } from '../packages/runtime/src/node/ssh-caller.ts';
import { createSshDoorUpgradeHandler } from '../packages/runtime/src/node/ssh-door.ts';
import { SshTargetManager } from '../packages/runtime/src/node/ssh-target.ts';
import {
  laneCodec,
  laneFrameFacts,
} from '../packages/runtime/src/transport/lane-codec.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import { freePort, until, waitConnected } from './support.ts';

const CALLER_TOKEN = 'c'.repeat(40);
const TARGET_TOKEN = 't'.repeat(40);
const INTRUDER_TOKEN = 'i'.repeat(40);
const CLI_ENTRY = resolve(import.meta.dir, '../packages/runtime/src/cli/main.ts');
const FAKE_SSH_BANNER = 'SSH-2.0-TestFakeSshd\r\n';

const tempDirs: string[] = [];

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

async function listenTcp(
  onSocket: (socket: TcpSocket) => void,
): Promise<{ server: TcpServer; port: number; close: () => Promise<void> }> {
  const server = createTcpServer(onSocket);
  await new Promise<void>((resolveListen, rejectListen) => {
    server.once('error', rejectListen);
    server.listen(0, '127.0.0.1', () => resolveListen());
  });
  const addr = server.address();
  if (addr === null || typeof addr === 'string') {
    throw new Error('failed to bind loopback tcp server');
  }
  return {
    server,
    port: addr.port,
    close: () =>
      new Promise<void>((resolveClose) => {
        server.close(() => resolveClose());
      }),
  };
}

describe('narrow SSH byte stream (ADR 0015)', () => {
  test('enforces default-deny schema rules and never enables node.ssh via fleet projection', () => {
    const defaultNode = NodeConfigSchema.parse({
      nodeId: 'workstation',
      brokers: [{ id: 'primary', url: 'http://127.0.0.1:8790', token: TARGET_TOKEN }],
    });
    expect(defaultNode.ssh.enabled).toBe(false);
    expect(defaultNode.ssh.allowCallers).toEqual([]);
    expect(defaultNode.ssh.port).toBe(22);

    const wildcard = FleetManifestSchema.safeParse({
      version: 1,
      members: {
        caller: { copy: 'full', zone: 'inner' },
        target: { copy: 'own', zone: 'inner' },
      },
      access: [{ from: 'caller', to: '*', ssh: true }],
    });
    expect(wildcard.success).toBe(false);

    const outerCaller = FleetManifestSchema.safeParse({
      version: 1,
      members: {
        caller: { copy: 'own', zone: 'outer' },
        target: { copy: 'own', zone: 'inner' },
      },
      access: [{ from: 'caller', to: 'target', ssh: true }],
    });
    expect(outerCaller.success).toBe(false);

    const valid = FleetManifestSchema.parse({
      version: 1,
      members: {
        caller: { copy: 'full', zone: 'inner' },
        target: { copy: 'own', zone: 'inner' },
      },
      access: [{ from: 'caller', to: 'target', ssh: true }],
    });
    const projectedBroker = applyBrokerTables(
      {
        nodes: [
          { id: 'caller', tokenSha256s: [sha256(CALLER_TOKEN)], zone: 'inner' },
          { id: 'target', tokenSha256s: [sha256(TARGET_TOKEN)], zone: 'inner' },
        ],
      },
      valid,
    );
    expect(projectedBroker.sshGrants).toEqual([{ caller: 'caller', target: 'target' }]);

    const projectedNode = applyNodeTables(
      {
        nodeId: 'target',
        brokers: [{ id: 'primary', url: 'http://127.0.0.1:8790', token: TARGET_TOKEN }],
      },
      nodeTables(valid, 'target'),
    );
    expect(projectedNode.ssh).toBeUndefined();
    expect(NodeConfigSchema.parse(projectedNode).ssh.enabled).toBe(false);
  });

  test('never compresses ssh:* packets in laneCodec even for large compressible payloads', () => {
    const encoder = new laneCodec.Encoder();
    const decoder = new laneCodec.Decoder();
    const payload = new Uint8Array(16 * 1024);
    payload.fill(0x41);
    const packet = {
      type: 2,
      nsp: '/' as const,
      data: [
        'ssh:data',
        {
          sessionId: crypto.randomUUID(),
          seq: 0,
          data: payload,
          bytes: payload.byteLength,
        },
      ],
    };
    const [frame] = encoder.encode(packet);
    expect(frame).toBeDefined();
    expect(laneFrameFacts(frame)?.compressed).toBe(false);

    let decodedPacket: unknown;
    decoder.on('decoded', (pkt) => {
      decodedPacket = pkt;
    });
    decoder.add(frame);
    expect(decodedPacket).toBeDefined();
  });

  test('abruptly vanished ssh-proxy callers never crash the agent with uncaught EPIPE, and early sshd data waits until after HTTP 101', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ssh-door-'));
    tempDirs.push(root);
    const sockPath = join(root, 'agent.sock');

    let uncaught = 0;
    const onUncaught = () => {
      uncaught += 1;
    };
    process.on('uncaughtException', onUncaught);

    let delayMs = 15;
    let mode: 'refuse' | 'early-data' | 'hold' = 'refuse';
    let replenishedBytes = 0;
    const seenPeers: Array<{ pid: number; uid: number } | undefined> = [];
    const fakeAgent: Parameters<typeof createSshDoorUpgradeHandler>[0] = {
      openSsh: async (req, callbacks) => {
        seenPeers.push(
          req.callerProcess === undefined
            ? undefined
            : { pid: req.callerProcess.pid, uid: req.callerProcess.uid },
        );
        if (mode === 'early-data') {
          // Emit remote banner data synchronously BEFORE resolving `openSsh` so `ssh-door` must
          // buffer it until after `HTTP/1.1 101 Switching Protocols` is written!
          callbacks.onData(Buffer.from(FAKE_SSH_BANNER));
          callbacks.onHalfClose();
          return {
            ok: true,
            session: {
              sessionId: crypto.randomUUID(),
              limits: {
                chunkBytes: 32 * 1024,
                windowBytes: 64 * 1024,
                maxLifetimeMs: 60_000,
                idleTimeoutMs: 60_000,
                slowConsumerTimeoutMs: 10_000,
              },
              send: () => true,
              replenish: (bytes) => {
                replenishedBytes += bytes;
              },
              halfClose: () => {},
              close: () => {},
            },
          };
        }
        if (mode === 'hold') {
          return {
            ok: true,
            session: {
              sessionId: crypto.randomUUID(),
              limits: {
                chunkBytes: 32 * 1024,
                windowBytes: 64 * 1024,
                maxLifetimeMs: 60_000,
                idleTimeoutMs: 60_000,
                slowConsumerTimeoutMs: 10_000,
              },
              send: () => true,
              replenish: () => {},
              halfClose: () => {},
              close: () => {},
            },
          };
        }
        await Bun.sleep(delayMs);
        return {
          ok: false,
          refused: {
            failure: 'denied',
            refusal: 'policy',
            detail: 'x'.repeat(200),
            retryAfterMs: null,
            transportCause: null,
          },
        };
      },
      // Unused methods for this door-only unit test:
      update: () => Promise.reject(new Error('unused')),
      invokeService: () => Promise.reject(new Error('unused')),
      observePeer: () => Promise.reject(new Error('unused')),
      brokerHealth: () => Promise.reject(new Error('unused')),
      devices: {
        invite: () => Promise.reject(new Error('unused')),
        list: () => Promise.reject(new Error('unused')),
        revoke: () => Promise.reject(new Error('unused')),
      },
      call: () => Promise.reject(new Error('unused')),
      openStream: () => {
        throw new Error('unused');
      },
      publishEvent: () => Promise.reject(new Error('unused')),
      subscribeEvents: () => {
        throw new Error('unused');
      },
      followState: () => {
        throw new Error('unused');
      },
      status: () => Promise.reject(new Error('unused')),
      drainLocal: () => Promise.resolve(),
      stop: () => Promise.resolve(),
      connected: true,
    };

    const handle = await serveNode({
      unix: { path: sockPath, mode: 0o600 },
      rawRoutes: [],
      onUpgrade: createSshDoorUpgradeHandler(fakeAgent),
    });
    try {
      // 1. 120 callers connect and reset/destroy while door is writing refusals -> zero uncaught errors!
      const reqStr = (to: string) =>
        `GET /ssh/proxy?to=${to} HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: stitchwire-ssh-v1\r\n\r\n`;
      for (let i = 0; i < 120; i++) {
        delayMs = i % 15;
        const c = connectUnix(sockPath);
        c.on('error', () => {});
        c.write(reqStr(i % 3 === 0 ? '!bad!' : 'node-b'));
        setTimeout(() => c.destroy(), i % 17);
        if (i % 30 === 0) await Bun.sleep(20);
      }
      await Bun.sleep(150);
      expect(uncaught).toBe(0);

      // 2. Early `onData` before `openSsh` resolves arrives STRICTLY AFTER `HTTP/1.1 101` header
      // and calls `session.replenish`.
      mode = 'early-data';
      const rawChunks: Buffer[] = [];
      const client = connectUnix(sockPath);
      await new Promise<void>((resolveDone, rejectDone) => {
        client.on('error', rejectDone);
        client.on('data', (chunk) => {
          rawChunks.push(Buffer.from(chunk));
          const joined = Buffer.concat(rawChunks);
          if (joined.includes(Buffer.from(FAKE_SSH_BANNER))) {
            client.destroy();
            resolveDone();
          }
        });
        client.write(reqStr('node-b'));
      });
      const wireBytes = Buffer.concat(rawChunks);
      const headerEnd = wireBytes.indexOf('\r\n\r\n');
      expect(headerEnd).toBeGreaterThan(0);
      const header = wireBytes.subarray(0, headerEnd).toString('utf8');
      expect(header.startsWith('HTTP/1.1 101 Switching Protocols')).toBe(true);
      const afterHeader = wireBytes.subarray(headerEnd + 4);
      // First frame byte after 101 header must be DATA (0x01), length = FAKE_SSH_BANNER.length.
      expect(afterHeader[0]).toBe(1);
      expect(afterHeader.readUInt32BE(1)).toBe(FAKE_SSH_BANNER.length);
      expect(afterHeader.subarray(5, 5 + FAKE_SSH_BANNER.length).toString('utf8')).toBe(
        FAKE_SSH_BANNER,
      );
      expect(replenishedBytes).toBe(FAKE_SSH_BANNER.length);
      // 3. `serveNode({ unix, onUpgrade })` reports kernel peer identity as `callerProcess`.
      const lastPeer = seenPeers.at(-1);
      expect(lastPeer).toBeDefined();
      expect(lastPeer?.pid).toBe(process.pid);
      expect(lastPeer?.uid).toBe(process.getuid?.() ?? lastPeer?.uid);

      // 4. `handle.shutdown()` closes an active upgraded SSH door socket cleanly.
      mode = 'hold';
      const held = connectUnix(sockPath);
      held.on('error', () => {});
      await new Promise<void>((resolveUpgraded) => {
        held.once('data', () => resolveUpgraded());
        held.write(reqStr('node-b'));
      });
      const heldClosed = new Promise<void>((resolveClosed) => {
        held.once('close', () => resolveClosed());
      });
      await handle.shutdown({ gracePeriodMs: 200, forceTimeoutMs: 500 });
      await heldClosed;
    } finally {
      await handle.shutdown().catch(() => {
        // Server was already shut down cleanly during the upgrade-termination assertion above.
      });
      process.off('uncaughtException', onUncaught);
    }
  });

  test('target refuses non-SSH listeners before forwarding a single caller byte, and cleans up in-flight dials on disconnect or stop', async () => {
    // 1. Non-SSH server (waits silently like Postgres/Redis, never sends SSH- banner) -> receives 0 bytes!
    let receivedByNonSsh = '';
    const nonSsh = await listenTcp((socket) => {
      socket.on('error', () => {});
      socket.on('data', (chunk) => {
        receivedByNonSsh += chunk.toString('utf8');
        socket.write('non-ssh-reply');
      });
    });

    // 2. Non-SSH banner server (sends SMTP-like greeting immediately) -> refused immediately!
    let receivedBySmtp = '';
    const smtpServer = await listenTcp((socket) => {
      socket.on('error', () => {});
      socket.write('220 mail.example ESMTP\r\n');
      socket.on('data', (chunk) => {
        receivedBySmtp += chunk.toString('utf8');
      });
    });

    try {
      const baseConfig = NodeConfigSchema.parse({
        nodeId: 'target',
        serves: true,
        brokers: [{ id: 'primary', url: 'http://127.0.0.1:8790', token: TARGET_TOKEN }],
        ssh: { enabled: true, port: smtpServer.port, allowCallers: ['caller'] },
      });
      const dummyTransport = {
        data: () => {},
        window: () => {},
        halfClose: () => {},
        close: () => {},
      };
      const req = (id: string) => ({
        open: {
          sessionId: id,
          ts: nowIso(),
          from: 'caller',
          to: 'target',
          initialWindowBytes: 256 * 1024,
        },
        limits: {
          chunkBytes: 32 * 1024,
          windowBytes: 256 * 1024,
          maxLifetimeMs: 60_000,
          idleTimeoutMs: 60_000,
          slowConsumerTimeoutMs: 30_000,
        },
      });

      // SMTP banner server is rejected immediately and never receives caller data.
      const tSmtp = new SshTargetManager(baseConfig);
      const smtpAcks: Array<{ accepted: boolean; detail: string }> = [];
      tSmtp.accept('primary', req(crypto.randomUUID()), dummyTransport, (ack) => {
        smtpAcks.push(ack);
      });
      expect(await until(() => smtpAcks.length > 0, 3_000)).toBe(true);
      expect(smtpAcks[0]?.accepted).toBe(false);
      expect(receivedBySmtp).toBe('');
      expect(tSmtp.activeCount()).toBe(0);

      // Silent non-SSH listener: caller data sent before banner is ignored, and disconnectLane
      // cancels the in-flight dial cleanly leaving 0 sessions!
      const nonSshConfig = NodeConfigSchema.parse({
        nodeId: 'target',
        serves: true,
        brokers: [{ id: 'primary', url: 'http://127.0.0.1:8790', token: TARGET_TOKEN }],
        ssh: { enabled: true, port: nonSsh.port, allowCallers: ['caller'] },
      });
      const tSilent = new SshTargetManager(nonSshConfig);
      const idSilent = crypto.randomUUID();
      const silentAcks: Array<{ accepted: boolean }> = [];
      tSilent.accept('primary', req(idSilent), dummyTransport, (ack) => {
        silentAcks.push(ack);
      });
      tSilent.data('primary', {
        sessionId: idSilent,
        seq: 0,
        data: new Uint8Array(Buffer.from('SELECT 1')),
        bytes: 8,
      });
      await Bun.sleep(80);
      expect(receivedByNonSsh).toBe('');
      tSilent.disconnectLane('primary');
      await Bun.sleep(80);
      expect(tSilent.activeCount()).toBe(0);
      expect(silentAcks[0]?.accepted).toBe(false);

      // stop() during an in-flight dial also leaves 0 active sessions.
      const tStop = new SshTargetManager(nonSshConfig);
      tStop.accept('primary', req(crypto.randomUUID()), dummyTransport, () => {});
      tStop.stop();
      await Bun.sleep(80);
      expect(tStop.activeCount()).toBe(0);
    } finally {
      await Promise.all([nonSsh.close(), smtpServer.close()]);
    }
  });

  test('small credit windows split chunks without deadlocking, and stalled readers with sub-chunk tail credit time out promptly', async () => {
    // 1. 16 KiB window with 20,000 byte write sends 16,384 bytes immediately instead of deadlocking.
    const sent: number[] = [];
    const openAcks: Array<
      Parameters<Parameters<SshCallerManager['open']>[1]['open']>[1]
    > = [];
    const caller = new SshCallerManager('caller');
    const openPromise = caller.open(
      { to: 'target' },
      {
        open: (_msg, ack) => {
          openAcks.push(ack);
          return true;
        },
        data: (frame) => sent.push(frame.bytes),
        window: () => {},
        halfClose: () => {},
        close: () => {},
      },
      { onData: () => {}, onDrain: () => {}, onHalfClose: () => {}, onClose: () => {} },
      2,
      2,
    );
    openAcks[0]?.({
      accepted: true,
      failure: 'none',
      refusal: 'none',
      retryAfterMs: null,
      transportCause: null,
      detail: '',
      limits: {
        chunkBytes: 32 * 1024,
        windowBytes: 16 * 1024,
        maxLifetimeMs: 60_000,
        idleTimeoutMs: 60_000,
        slowConsumerTimeoutMs: 1_000,
      },
      targetInitialWindowBytes: 16 * 1024,
    });
    const opened = await openPromise;
    expect(opened.ok).toBe(true);
    if (!opened.ok) throw new Error('expected open');
    opened.session.send(new Uint8Array(20_000));
    expect(sent).toEqual([16 * 1024]);
    caller.window({ sessionId: opened.session.sessionId, creditBytes: 16 * 1024 });
    expect(sent).toEqual([16 * 1024, 20_000 - 16 * 1024]);
    caller.stop();

    // 2. Broker SshRouter: revoking during pending open refuses open (active 0) AND stalled reader
    // with 768 bytes of credit left closes within slowConsumerTimeoutMs (1s).
    const admission = BrokerConfigSchema.parse({
      nodes: [
        { id: 'a', tokenSha256s: [sha256(CALLER_TOKEN)], zone: 'inner' },
        { id: 'b', tokenSha256s: [sha256(TARGET_TOKEN)], zone: 'inner' },
      ],
      admission: { sshSlowConsumerTimeoutMs: 1_000 },
    }).admission;
    const targetAckCbs: Array<
      (ack: Parameters<Parameters<SshSink['accept']>[2]>[0]) => void
    > = [];
    const closedReasons: string[] = [];
    const sink: SshSink = {
      accept: (_s, _r, ack) => {
        targetAckCbs.push(ack);
      },
      data: () => {},
      window: () => {},
      halfClose: () => {},
      close: (_s, frame) => closedReasons.push(frame.reason),
      auditOpen: () => {},
      auditClose: () => {},
    };
    const router = new SshRouter(admission, sink, 2);
    const idPending = crypto.randomUUID();
    const pendingResults: Array<{ accepted: boolean }> = [];
    router.open(
      {
        sessionId: idPending,
        ts: nowIso(),
        from: 'a',
        to: 'b',
        initialWindowBytes: 256 * 1024,
      },
      'ca',
      'cb',
      (res) => {
        pendingResults.push(res);
      },
    );
    router.revokeDisallowed(() => false);
    targetAckCbs.at(-1)?.({
      accepted: true,
      failure: 'none',
      refusal: 'none',
      retryAfterMs: null,
      transportCause: null,
      detail: '',
      initialWindowBytes: 256 * 1024,
    });
    expect(pendingResults[0]?.accepted).toBe(false);
    expect(router.activeCount()).toBe(0);

    const idSlow = crypto.randomUUID();
    router.open(
      {
        sessionId: idSlow,
        ts: nowIso(),
        from: 'a',
        to: 'b',
        initialWindowBytes: 256 * 1024,
      },
      'ca',
      'cb',
      () => {},
    );
    targetAckCbs.at(-1)?.({
      accepted: true,
      failure: 'none',
      refusal: 'none',
      retryAfterMs: null,
      transportCause: null,
      detail: '',
      initialWindowBytes: 256 * 1024,
    });
    expect(router.activeCount()).toBe(1);
    for (let i = 0; i < 7; i++) {
      router.data('cb', {
        sessionId: idSlow,
        seq: i,
        data: new Uint8Array(32 * 1024),
        bytes: 32 * 1024,
      });
    }
    // Leaves 768 bytes (< chunkBytes) remaining in the 256 KiB credit window.
    router.data('cb', {
      sessionId: idSlow,
      seq: 7,
      data: new Uint8Array(32_000),
      bytes: 32_000,
    });
    expect(await until(() => router.activeCount() === 0, 3_000)).toBe(true);
    expect(closedReasons).toContain('slow-consumer');
    router.stop();
  });

  test('carries bidirectional bytes across credit window, supports half-close, logs metadata-only audit, and refuses unauthorized or disabled targets', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ssh-e2e-'));
    tempDirs.push(root);
    const runDir = join(root, 'run');
    mkdirSync(runDir, { recursive: true, mode: 0o700 });
    const dropInDir = join(root, 'services.d');
    mkdirSync(dropInDir, { recursive: true, mode: 0o700 });

    const SECRET_KEYSTROKE = 'TOP_SECRET_SSH_PAYLOAD_987654321';
    const TAIL_AFTER_EOF = 'TRAILING_REMOTE_OUTPUT_AFTER_STDIN_EOF\n';

    const fakeSshd = await listenTcp((socket) => {
      socket.write(FAKE_SSH_BANNER);
      socket.on('data', (chunk) => {
        socket.write(chunk);
      });
      socket.on('end', () => {
        socket.end(TAIL_AFTER_EOF);
      });
    });

    const port = freePort();
    const auditPath = join(root, 'broker-audit.jsonl');
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath,
        nodes: [
          { id: 'caller', tokenSha256s: [sha256(CALLER_TOKEN)], zone: 'inner' },
          { id: 'target', tokenSha256s: [sha256(TARGET_TOKEN)], zone: 'inner' },
          { id: 'disabled', tokenSha256s: [sha256(INTRUDER_TOKEN)], zone: 'inner' },
        ],
        sshGrants: [
          { caller: 'caller', target: 'target' },
          { caller: 'caller', target: 'disabled' },
        ],
        admission: {
          sshWindowBytes: 64 * 1024,
          maxSshSessionsPerPair: 2,
          maxSshSessionsPerTarget: 4,
        },
      }),
    );

    const callerSocket = join(runDir, 'caller.sock');
    const targetSocket = join(runDir, 'target.sock');
    const disabledSocket = join(runDir, 'disabled.sock');

    const callerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSocket,
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${port}`, token: CALLER_TOKEN },
        ],
      }),
    );
    const targetAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'target',
        serves: true,
        agentSocket: targetSocket,
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${port}`, token: TARGET_TOKEN },
        ],
        services: { bindings: [], grants: [], namespaces: [], dropInDir },
        ssh: {
          enabled: true,
          port: fakeSshd.port,
          allowCallers: ['caller'],
        },
      }),
    );
    const disabledAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'disabled',
        serves: true,
        agentSocket: disabledSocket,
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${port}`, token: INTRUDER_TOKEN },
        ],
      }),
    );

    try {
      await waitConnected(callerAgent, targetAgent, disabledAgent);

      const runProxy = async (args: string[]) => {
        const proc = Bun.spawn(['bun', CLI_ENTRY, ...args], {
          stdout: 'pipe',
          stderr: 'pipe',
        });
        const [stdout, stderr, exitCode] = await Promise.all([
          new Response(proc.stdout).bytes(),
          new Response(proc.stderr).text(),
          proc.exited,
        ]);
        return { stdout, stderr, exitCode };
      };

      const deniedDisabled = await runProxy([
        'ssh-proxy',
        'disabled',
        '--socket',
        callerSocket,
      ]);
      expect(deniedDisabled.exitCode).not.toBe(0);
      expect(deniedDisabled.stdout.byteLength).toBe(0);
      expect(deniedDisabled.stderr).toContain('disabled');

      const deniedPolicy = await runProxy([
        'ssh-proxy',
        'target',
        '--socket',
        disabledSocket,
      ]);
      expect(deniedPolicy.exitCode).not.toBe(0);
      expect(deniedPolicy.stdout.byteLength).toBe(0);
      expect(deniedPolicy.stderr).toMatch(/denied|policy/i);

      const burst = Buffer.concat([
        Buffer.from(`${SECRET_KEYSTROKE}\n`),
        randomBytes(220 * 1024),
      ]);
      const proxyProc = Bun.spawn(
        ['bun', CLI_ENTRY, 'ssh-proxy', 'target', '--socket', callerSocket],
        { stdin: 'pipe', stdout: 'pipe', stderr: 'pipe' },
      );
      proxyProc.stdin.write(burst);
      proxyProc.stdin.end();
      const [stdoutBytes, stderrText, exitCode] = await Promise.all([
        new Response(proxyProc.stdout).bytes(),
        new Response(proxyProc.stderr).text(),
        proxyProc.exited,
      ]);
      expect(exitCode).toBe(0);
      expect(stderrText).toBe('');
      const expected = Buffer.concat([
        Buffer.from(FAKE_SSH_BANNER),
        burst,
        Buffer.from(TAIL_AFTER_EOF),
      ]);
      expect(Buffer.from(stdoutBytes).equals(expected)).toBe(true);

      await broker.stop();
      const auditText = readFileSync(auditPath, 'utf8');
      expect(auditText).not.toContain(SECRET_KEYSTROKE);
      expect(auditText).not.toContain(TAIL_AFTER_EOF);
      const AuditRowSchema = z.object({
        kind: z.string(),
        from: z.string().optional(),
        to: z.string().optional(),
        callerProcess: z
          .object({
            pid: z.number(),
            uid: z.number(),
            executable: z.string().nullable(),
            name: z.string().nullable(),
          })
          .nullable()
          .optional(),
        accepted: z.boolean().optional(),
        reason: z.string().optional(),
        callerToTargetBytes: z.number().optional(),
        targetToCallerBytes: z.number().optional(),
      });
      const JournalFrameSchema = z.object({
        event: AuditRowSchema.optional(),
      });
      const records = auditText
        .trim()
        .split('\n')
        .flatMap((line) => {
          const parsed = JournalFrameSchema.safeParse(JSON.parse(line));
          return parsed.success && parsed.data.event !== undefined
            ? [parsed.data.event]
            : [];
        });
      expect(
        records.some(
          (r) =>
            r.kind === 'ssh-open' &&
            r.from === 'caller' &&
            r.to === 'target' &&
            r.accepted === true &&
            r.callerProcess !== null &&
            r.callerProcess !== undefined &&
            r.callerProcess.pid > 0,
        ),
      ).toBe(true);
      expect(
        records.some(
          (r) =>
            r.kind === 'ssh-close' &&
            r.from === 'caller' &&
            r.to === 'target' &&
            r.reason === 'completed' &&
            r.callerToTargetBytes === burst.byteLength &&
            r.targetToCallerBytes === expected.byteLength,
        ),
      ).toBe(true);
    } finally {
      await Promise.allSettled([
        callerAgent.stop(),
        targetAgent.stop(),
        disabledAgent.stop(),
        broker.stop(),
        fakeSshd.close(),
      ]);
    }
  });

  test('revoking an SSH grant via a newer signed fleet edition terminates live sessions immediately and refuses subsequent opens', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ssh-revoke-'));
    tempDirs.push(root);
    const runDir = join(root, 'run');
    mkdirSync(runDir, { recursive: true, mode: 0o700 });

    const fakeSshd = await listenTcp((socket) => {
      socket.write(FAKE_SSH_BANNER);
      socket.on('data', (chunk) => socket.write(chunk));
    });

    const { privateKeyPem, publicKey } = generateSigningKey();
    const trust = [{ id: 'op-1', publicKey }];
    const manifestWithSsh: FleetManifest = {
      version: 1,
      members: {
        caller: { copy: 'full', zone: 'inner' },
        target: { copy: 'own', zone: 'inner' },
      },
      access: [{ from: 'caller', to: 'target', ssh: true }],
      topics: {},
      topicNamespaces: {},
      serviceNamespaces: {},
    };
    const manifestWithoutSsh: FleetManifest = {
      ...manifestWithSsh,
      access: [{ from: 'caller', to: 'target', peer: true }],
    };

    const edition1 = buildBundle({
      manifest: manifestWithSsh,
      serial: 1,
      issuedAt: nowIso(),
      keyId: 'op-1',
      privateKeyPem,
    });
    const edition2 = buildBundle({
      manifest: manifestWithoutSsh,
      serial: 2,
      issuedAt: nowIso(),
      keyId: 'op-1',
      privateKeyPem,
    });

    const brokerCopy = join(root, 'broker-fleet-bundle.json');
    const brokerConfigPath = join(root, 'broker.json');
    writeFileSync(brokerCopy, `${JSON.stringify(edition1, null, 2)}\n`);
    const port = freePort();
    const rawBroker = applyBrokerTables(
      JSON.parse(
        JSON.stringify({
          port,
          auditPath: join(root, 'audit.jsonl'),
          fleet: { trust, copy: brokerCopy, pollMs: 200 },
          nodes: [
            { id: 'caller', tokenSha256s: [sha256(CALLER_TOKEN)], zone: 'inner' },
            { id: 'target', tokenSha256s: [sha256(TARGET_TOKEN)], zone: 'inner' },
          ],
        }),
      ),
      manifestWithSsh,
    );
    writeFileSync(brokerConfigPath, `${JSON.stringify(rawBroker, null, 2)}\n`);

    const broker = await startBroker(loadBrokerConfig(brokerConfigPath), {
      configPath: brokerConfigPath,
    });
    const callerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: join(runDir, 'caller.sock'),
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${port}`, token: CALLER_TOKEN },
        ],
      }),
    );
    const targetAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'target',
        serves: true,
        agentSocket: join(runDir, 'target.sock'),
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${port}`, token: TARGET_TOKEN },
        ],
        ssh: { enabled: true, port: fakeSshd.port, allowCallers: ['caller'] },
      }),
    );

    try {
      await waitConnected(callerAgent, targetAgent);
      let closedReason: string | null = null;
      const opened = await callerAgent.openSsh(
        { to: 'target' },
        {
          onData: () => {},
          onDrain: () => {},
          onHalfClose: () => {},
          onClose: (reason) => {
            closedReason = reason;
          },
        },
      );
      expect(opened.ok).toBe(true);

      // Publish edition 2 (SSH grant removed) to the broker!
      const pub = createRealtimeClient(wireContract, {
        url: `http://127.0.0.1:${port}`,
        peers: { client: () => loadLanePeer(undefined) },
        auth: () => ({
          nodeId: 'caller',
          token: CALLER_TOKEN,
          serves: false,
          version: '0.0.0-test',
          protocolVersion: WIRE_PROTOCOL_VERSION,
        }),
        transports: ['websocket'],
        withCredentials: false,
      });
      pub.connect();
      try {
        expect(await until(() => pub.connected, 5_000)).toBe(true);
        const ack = await pub.request(
          'fleet:publish',
          { bundle: edition2 },
          { timeoutMs: 5_000 },
        );
        expect(ack.accepted).toBe(true);
      } finally {
        pub.disconnect();
      }

      // Live session is immediately terminated with reason 'denied', and new opens are refused.
      expect(await until(() => closedReason === 'denied', 5_000)).toBe(true);
      const afterRevoke = await callerAgent.openSsh(
        { to: 'target' },
        { onData: () => {}, onDrain: () => {}, onHalfClose: () => {}, onClose: () => {} },
      );
      expect(afterRevoke.ok).toBe(false);
      if (!afterRevoke.ok) expect(afterRevoke.refused.refusal).toBe('policy');
    } finally {
      await Promise.allSettled([
        callerAgent.stop(),
        targetAgent.stop(),
        broker.stop(),
        fakeSshd.close(),
      ]);
    }
  });

  test('blocks foreign sessionId injection from a third node, survives unrelated drop-in reload, enforces per-pair concurrency cap, and tears down on broker disconnect', async () => {
    const root = mkdtempSync(join(tmpdir(), 'sw-ssh-sec-'));
    tempDirs.push(root);
    const runDir = join(root, 'run');
    mkdirSync(runDir, { recursive: true, mode: 0o700 });
    const dropInDir = join(root, 'services.d');
    mkdirSync(dropInDir, { recursive: true, mode: 0o700 });

    const serverSockets: Array<{ destroy(): void }> = [];
    const fakeSshd = await listenTcp((socket) => {
      serverSockets.push(socket);
      socket.write(FAKE_SSH_BANNER);
      socket.on('data', (chunk) => socket.write(chunk));
    });

    const port = freePort();
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath: join(root, 'broker-audit.jsonl'),
        nodes: [
          { id: 'caller', tokenSha256s: [sha256(CALLER_TOKEN)], zone: 'inner' },
          { id: 'target', tokenSha256s: [sha256(TARGET_TOKEN)], zone: 'inner' },
          { id: 'intruder', tokenSha256s: [sha256(INTRUDER_TOKEN)], zone: 'inner' },
        ],
        sshGrants: [{ caller: 'caller', target: 'target' }],
        admission: { maxSshSessionsPerPair: 2, maxSshSessionsPerTarget: 4 },
      }),
    );

    const callerSocket = join(runDir, 'caller.sock');
    const targetSocket = join(runDir, 'target.sock');
    const callerAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'caller',
        serves: false,
        agentSocket: callerSocket,
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${port}`, token: CALLER_TOKEN },
        ],
      }),
    );
    const targetAgent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'target',
        serves: true,
        agentSocket: targetSocket,
        brokers: [
          { id: 'primary', url: `http://127.0.0.1:${port}`, token: TARGET_TOKEN },
        ],
        services: { bindings: [], grants: [], namespaces: [], dropInDir },
        ssh: { enabled: true, port: fakeSshd.port, allowCallers: ['caller'] },
      }),
    );

    const intruderClient = createRealtimeClient(wireContract, {
      url: `http://127.0.0.1:${port}`,
      peers: { client: () => loadLanePeer(undefined) },
      auth: () => ({
        nodeId: 'intruder',
        token: INTRUDER_TOKEN,
        serves: false,
        version: '0.0.0-test',
        protocolVersion: WIRE_PROTOCOL_VERSION,
      }),
      transports: ['websocket'],
      withCredentials: false,
    });

    try {
      await waitConnected(callerAgent, targetAgent);
      intruderClient.connect();
      expect(await until(() => intruderClient.connected, 5_000)).toBe(true);

      const received: Buffer[] = [];
      let closedReason: string | null = null;
      const open1 = await callerAgent.openSsh(
        { to: 'target' },
        {
          onData: (chunk) => received.push(Buffer.from(chunk)),
          onDrain: () => {},
          onHalfClose: () => {},
          onClose: (reason) => {
            closedReason = reason;
          },
        },
      );
      expect(open1.ok).toBe(true);
      if (!open1.ok) throw new Error('expected session 1 to open');
      const liveId = open1.session.sessionId;
      expect(
        await until(() => Buffer.concat(received).toString() === FAKE_SSH_BANNER, 5_000),
      ).toBe(true);

      const poisoned = Buffer.from('INJECTED_BY_INTRUDER');
      intruderClient.emit('ssh:data', {
        sessionId: liveId,
        seq: 0,
        data: new Uint8Array(poisoned),
        bytes: poisoned.byteLength,
      });
      intruderClient.emit('ssh:half-close', { sessionId: liveId, lastSeq: 0 });
      intruderClient.emit('ssh:close', { sessionId: liveId, reason: 'caller-closed' });

      await Bun.sleep(100);
      expect(closedReason).toBeNull();
      expect(Buffer.concat(received).toString()).toBe(FAKE_SSH_BANNER);

      writeFileSync(join(dropInDir, 'unrelated.json'), '{not-valid-service-json');
      await Bun.sleep(100);
      open1.session.send(Buffer.from('still-alive'));
      expect(
        await until(
          () => Buffer.concat(received).toString() === `${FAKE_SSH_BANNER}still-alive`,
          5_000,
        ),
      ).toBe(true);

      const open2 = await callerAgent.openSsh(
        { to: 'target' },
        { onData: () => {}, onDrain: () => {}, onHalfClose: () => {}, onClose: () => {} },
      );
      expect(open2.ok).toBe(true);
      const open3 = await callerAgent.openSsh(
        { to: 'target' },
        { onData: () => {}, onDrain: () => {}, onHalfClose: () => {}, onClose: () => {} },
      );
      expect(open3.ok).toBe(false);
      if (!open3.ok) expect(open3.refused.refusal).toBe('capacity');

      await broker.stop();
      expect(await until(() => closedReason !== null, 5_000)).toBe(true);
      expect(['disconnect', 'shutdown']).toContain(closedReason ?? '');
    } finally {
      intruderClient.disconnect();
      for (const s of serverSockets) s.destroy();
      await Promise.allSettled([
        callerAgent.stop(),
        targetAgent.stop(),
        broker.stop(),
        fakeSshd.close(),
      ]);
    }
  });
});
