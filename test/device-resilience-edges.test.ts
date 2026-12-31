/**
 * Edge-case resilience tests for multi-broker device pairing and durable local revocation:
 * 1. Lost pairing answer during `pair()` and `add(link:)` keeps the broker + key + pairing in
 *    vault so failover succeeds, while explicit `pairing-refused` prunes a pending broker.
 * 2. Two brokers that accept and immediately drop connections back off instead of storming.
 * 3. Unwritable revocation directory refuses `revoke` with a reason instead of claiming success.
 * 4. Damaged `revoked-devices.json` fails closed for all devices, preserves the file untouched,
 *    and exposes the damage in `/status` and `doctor`.
 */

import { afterEach, describe, expect, setDefaultTimeout, test } from 'bun:test';
import {
  chmodSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { createConnection, createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import { DEVICE_PAIRING_LINK_PREFIX } from '../packages/contracts/src/device/contracts.ts';
import { createWireClient } from '../packages/local-client/src/client.ts';
import {
  createServiceIngress,
  serviceCaller,
} from '../packages/local-client/src/ingress.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { nodeChecks } from '../packages/runtime/src/cli/doctor-node.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import {
  RevokedDeviceStore,
  revokedDevicesPath,
} from '../packages/runtime/src/node/revoked-devices.ts';
import { makeDeviceIdentity, phone, readPairingLink } from './device-stand.ts';
import { freePort, until, waitConnected } from './support.ts';
import { buildSwiftDriverFirst, hasSwift, swiftDriverBinary } from './swift-driver.ts';

setDefaultTimeout(30_000);

const DESK_TOKEN = 'desk-edges'.padEnd(40, 'e');

const cleanups: Array<() => Promise<unknown> | unknown> = [];
const tempDirs: string[] = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    try {
      await fn?.();
    } catch {
      // Best-effort cleanup.
    }
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

const LineSchema = z.record(z.string(), z.unknown());
type Line = z.infer<typeof LineSchema>;

function driveSwift(binary: string, vault: string) {
  const child = Bun.spawn([binary, vault], {
    stdin: 'pipe',
    stdout: 'pipe',
    stderr: 'inherit',
  });
  const answers = new Map<unknown, (line: Line) => void>();
  let last = 0;
  void (async () => {
    let rest = '';
    for await (const bytes of child.stdout.pipeThrough(new TextDecoderStream())) {
      const lines = (rest + bytes).split('\n');
      rest = lines.pop() ?? '';
      for (const raw of lines) {
        if (!raw.trim()) continue;
        const line = LineSchema.parse(JSON.parse(raw));
        answers.get(line.id)?.(line);
      }
    }
  })();
  return {
    ask(command: Line): Promise<Line> {
      last += 1;
      const id = last;
      const answer = new Promise<Line>((resolve) => answers.set(id, resolve));
      child.stdin.write(`${JSON.stringify({ id, ...command })}\n`);
      child.stdin.flush();
      return answer;
    },
    async stop() {
      child.kill();
      await child.exited;
    },
  };
}

type ProxyMode = 'pass' | 'mute' | 'drop';

async function startFaultProxy(targetPort: number) {
  const state: { mode: ProxyMode; conns: number } = { mode: 'pass', conns: 0 };
  const sockets = new Set<Socket>();
  const server = createServer((client) => {
    state.conns += 1;
    const mode = state.mode;
    const upstream = createConnection({ host: '127.0.0.1', port: targetPort });
    sockets.add(client);
    sockets.add(upstream);
    let clientChunks = 0;
    let muted = false;
    let dropScheduled = false;
    client.on('data', (chunk) => {
      clientChunks += 1;
      if (mode === 'mute' && clientChunks >= 2 && !muted) {
        // Forward the handshake to the broker so it persists the pairing, then drop the reply.
        muted = true;
        setTimeout(() => {
          client.destroy();
          upstream.destroy();
        }, 500);
      }
      upstream.write(chunk);
    });
    upstream.on('data', (chunk) => {
      if (!muted) client.write(chunk);
      if (mode === 'drop' && !dropScheduled && clientChunks >= 2) {
        dropScheduled = true;
        setTimeout(() => {
          client.destroy();
          upstream.destroy();
        }, 100);
      }
    });
    client.on('error', () => upstream.destroy());
    upstream.on('error', () => client.destroy());
    client.on('close', () => upstream.destroy());
    upstream.on('close', () => client.destroy());
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const addr = server.address();
  if (addr === null || typeof addr === 'string') throw new Error('proxy bind failed');
  const closeAll = async () => {
    for (const s of sockets) s.destroy();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  cleanups.push(closeAll);
  return { port: addr.port, state, close: closeAll };
}

function makePingService(root: string) {
  const descriptor = {
    service: 'owner.board',
    revision: 'r1',
    maxInflight: 8,
    operations: [
      {
        id: 'ping',
        path: '/ping',
        effect: 'read' as const,
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 15_000 },
        response: { kind: 'unary' as const },
      },
    ],
  };
  const socketPath = join(root, 'owner.board.sock');
  const descriptorPath = join(root, 'owner.board.desc.json');
  writeFileSync(descriptorPath, JSON.stringify(descriptor));
  const ingress = createServiceIngress({
    descriptor,
    handler: async (request) => {
      const caller = serviceCaller({ req: request });
      if (caller === undefined) return new Response(null, { status: 500 });
      return Response.json({ ok: true, caller: caller.caller });
    },
  });
  const server = bindUnixSocket({ path: socketPath, mode: 0o600 }, (unix) =>
    Bun.serve({ unix, fetch: (req) => ingress(req) }),
  );
  cleanups.push(() => server.stop(true));
  const declPath = join(root, 'board.decl.json');
  writeFileSync(
    declPath,
    JSON.stringify({
      binding: {
        service: 'owner.board',
        descriptorPath,
        socketPath,
        endpointPath: '/invoke',
        maxInflight: 8,
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 15_000 },
      },
      callers: [],
      devices: [{ kind: 'service-read' }],
    }),
  );
  return { declPath };
}

function makeBrokerConfig(root: string, name: string, port: number) {
  const dir = join(root, `broker-${name}`);
  mkdirSync(dir, { recursive: true });
  return BrokerConfigSchema.parse({
    host: '0.0.0.0',
    port,
    auditPath: join(dir, 'audit.jsonl'),
    nodes: [{ id: 'desk', tokenSha256s: [sha256(DESK_TOKEN)], zone: 'inner' }],
    serviceNamespaces: { desk: ['owner.'] },
  });
}

function rewriteLinkUrls(link: string, urlsByBroker: string[][]): string {
  const parsed = readPairingLink(link);
  return `${DEVICE_PAIRING_LINK_PREFIX}${Buffer.from(
    JSON.stringify({
      ...parsed,
      brokers: parsed.brokers.map((b, i) => ({
        ...b,
        urls: urlsByBroker[i] ?? b.urls,
      })),
    }),
  ).toString('base64url')}`;
}

const VaultAccessSchema = z.object({
  brokers: z.array(
    z.object({
      urls: z.array(z.string()),
      device: z.string(),
      key: z.string(),
      pairing: z.unknown().optional(),
    }),
  ),
});

buildSwiftDriverFirst();

describe('multi-broker device edge cases', () => {
  test.skipIf(!hasSwift)(
    'lost pairing reply during pair() keeps the second broker with its key and pairing, and fails over cleanly when broker A dies',
    async () => {
      const root = makeTempDir('sw-dev-lost-pair-');
      const vault = join(root, 'vault');
      mkdirSync(vault);
      const portA = freePort();
      const portB = freePort();
      const service = makePingService(root);
      const brokerA = await startBroker(makeBrokerConfig(root, 'a', portA));
      const brokerB = await startBroker(makeBrokerConfig(root, 'b', portB));
      let aStopped = false;
      cleanups.push(async () => {
        if (!aStopped) await brokerA.stop();
      });
      cleanups.push(() => brokerB.stop());

      const proxyA = await startFaultProxy(portA);
      const proxyB = await startFaultProxy(portB);

      const agent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'desk',
          agentSocket: join(root, 'desk.sock'),
          brokers: [
            { id: 'a', url: `http://127.0.0.1:${portA}`, token: DESK_TOKEN },
            { id: 'b', url: `http://127.0.0.1:${portB}`, token: DESK_TOKEN },
          ],
          services: {
            bindings: [],
            grants: [],
            namespaces: ['owner.'],
            descriptors: [service.declPath],
          },
        }),
        undefined,
        undefined,
        { legacyAgentSocket: null },
      );
      cleanups.push(() => agent.stop());
      expect(
        await until(
          async () => (await agent.status()).lanes.every((l) => l.connected),
          5_000,
        ),
      ).toBe(true);

      const wire = createWireClient({ socketPath: agent.socketPath });
      cleanups.push(() => wire.close());

      const invited = await wire.devices.invite({ nodes: ['desk'] });
      if (invited.status !== 'invited') throw new Error(JSON.stringify(invited));
      const link = rewriteLinkUrls(invited.link, [
        [`http://127.0.0.1:${proxyA.port}`],
        [`http://127.0.0.1:${proxyB.port}`],
      ]);

      // Mute broker B's reply so B persists the device while the phone never sees its welcome.
      proxyB.state.mode = 'mute';
      const client = driveSwift(await swiftDriverBinary(), vault);
      cleanups.push(() => client.stop());

      const paired = await client.ask({ do: 'pair', link });
      const deviceId = String(paired.device ?? '');
      expect(deviceId).toStartWith('device-');

      // Phone must keep BOTH brokers in vault (B still carrying its key and `pairing`), and broker B has it.
      const accessBefore = VaultAccessSchema.parse(
        JSON.parse(readFileSync(join(vault, 'access'), 'utf8')),
      );
      expect(accessBefore.brokers).toHaveLength(2);
      expect(accessBefore.brokers[0]?.pairing).toBeUndefined();
      expect(accessBefore.brokers[1]?.pairing).toBeDefined();

      const listed = await wire.devices.list();
      expect(listed.devices[0]?.brokers.every((b) => b.paired)).toBe(true);

      // Restore proxy B, kill broker A: phone enters broker B with its saved key and answers 200.
      proxyB.state.mode = 'pass';
      await proxyA.close();
      await brokerA.stop();
      aStopped = true;

      const reply = await client.ask({
        do: 'call',
        node: 'desk',
        service: 'owner.board',
        operation: 'ping',
        timeout: 8,
      });
      expect(reply).toMatchObject({ status: 200 });

      // Once admitted by broker B, its pending `pairing` metadata is cleared in vault.
      expect(
        await until(() => {
          const updated = VaultAccessSchema.parse(
            JSON.parse(readFileSync(join(vault, 'access'), 'utf8')),
          );
          return updated.brokers.every((b) => b.pairing === undefined);
        }, 3_000),
      ).toBe(true);
    },
  );

  test.skipIf(!hasSwift)(
    'lost reply during add(link:) persists the broker before dialling, and pairing-refused prunes a pending broker',
    async () => {
      const root = makeTempDir('sw-dev-lost-add-');
      const vault = join(root, 'vault');
      mkdirSync(vault);
      const portA = freePort();
      const portB = freePort();
      const service = makePingService(root);
      const brokerA = await startBroker(makeBrokerConfig(root, 'a', portA));
      const brokerB = await startBroker(makeBrokerConfig(root, 'b', portB));
      let aStopped = false;
      cleanups.push(async () => {
        if (!aStopped) await brokerA.stop();
      });
      cleanups.push(() => brokerB.stop());

      const proxyB = await startFaultProxy(portB);

      const agent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'desk',
          agentSocket: join(root, 'desk.sock'),
          brokers: [
            { id: 'a', url: `http://127.0.0.1:${portA}`, token: DESK_TOKEN },
            { id: 'b', url: `http://127.0.0.1:${portB}`, token: DESK_TOKEN },
          ],
          services: {
            bindings: [],
            grants: [],
            namespaces: ['owner.'],
            descriptors: [service.declPath],
          },
        }),
        undefined,
        undefined,
        { legacyAgentSocket: null },
      );
      cleanups.push(() => agent.stop());
      expect(
        await until(
          async () => (await agent.status()).lanes.every((l) => l.connected),
          5_000,
        ),
      ).toBe(true);

      const wire = createWireClient({ socketPath: agent.socketPath });
      cleanups.push(() => wire.close());

      // Pair on broker A first.
      const invA = await wire.devices.invite({
        lane: 'a',
        url: `http://127.0.0.1:${portA}`,
      });
      if (invA.status !== 'invited') throw new Error(JSON.stringify(invA));

      const client = driveSwift(await swiftDriverBinary(), vault);
      cleanups.push(() => client.stop());

      const paired = await client.ask({ do: 'pair', link: invA.link });
      const deviceId = String(paired.device ?? '');
      expect(deviceId).toStartWith('device-');

      // Invite broker B for this device, mute B's reply during add(link:).
      const invB = await wire.devices.invite({
        forDevice: deviceId,
        nodes: ['desk'],
      });
      if (invB.status !== 'invited') throw new Error(JSON.stringify(invB));
      const linkB = rewriteLinkUrls(invB.link, [[`http://127.0.0.1:${proxyB.port}`]]);

      proxyB.state.mode = 'mute';
      const addRes = await client.ask({ do: 'add', link: linkB });
      expect(addRes.error).toBe('cannotConnectToHost');

      // Even though add(link:) returned cannotConnectToHost, vault persisted broker B + key + pairing.
      const savedAfterLostAdd = VaultAccessSchema.parse(
        JSON.parse(readFileSync(join(vault, 'access'), 'utf8')),
      );
      expect(savedAfterLostAdd.brokers).toHaveLength(2);
      expect(savedAfterLostAdd.brokers[1]?.pairing).toBeDefined();

      // Now unmute B and kill A: phone fails over into broker B and answers 200.
      proxyB.state.mode = 'pass';
      await brokerA.stop();
      aStopped = true;
      expect(
        await client.ask({
          do: 'call',
          node: 'desk',
          service: 'owner.board',
          operation: 'ping',
          timeout: 8,
        }),
      ).toMatchObject({ status: 200 });

      // Negative control 1: a bogus/expired broker in add(link:) is pruned on `pairing-refused`.
      const badLink = rewriteLinkUrls(invB.link, [[`http://127.0.0.1:${portB}`]]);
      const badAdd = await client.ask({ do: 'add', link: badLink });
      expect(String(badAdd.error)).toContain('pairingRefused');
      const afterRefused = VaultAccessSchema.parse(
        JSON.parse(readFileSync(join(vault, 'access'), 'utf8')),
      );
      expect(afterRefused.brokers).toHaveLength(2);
      expect(afterRefused.brokers.every((b) => b.pairing === undefined)).toBe(true);

      // Negative control 2: a pending broker left in vault whose invitation expired is pruned
      // automatically by `enterAnyBroker()` when it answers `pairing-refused`, leaving live B intact.
      await client.stop();
      const rawVault = JSON.parse(readFileSync(join(vault, 'access'), 'utf8'));
      const deadPending = {
        urls: [`http://127.0.0.1:${portB}`],
        device: deviceId,
        key: 'unused-pending-token'.padEnd(43, 'u'),
        pairing: {
          code: 'expired-code'.padEnd(22, 'x'),
          name: 'Phone',
          publicKey: 'A'.repeat(43),
          signature: 'B'.repeat(86),
        },
      };
      // Put the stale pending broker first so `enterAnyBroker()` tries it immediately, then falls back to B.
      rawVault.brokers = [deadPending, rawVault.brokers[1]];
      writeFileSync(join(vault, 'access'), JSON.stringify(rawVault));

      const client2 = driveSwift(await swiftDriverBinary(), vault);
      cleanups.push(() => client2.stop());
      expect(await client2.ask({ do: 'restore' })).toMatchObject({ device: deviceId });
      expect(
        await client2.ask({
          do: 'call',
          node: 'desk',
          service: 'owner.board',
          operation: 'ping',
          timeout: 8,
        }),
      ).toMatchObject({ status: 200 });
      expect(
        await until(() => {
          const pruned = VaultAccessSchema.parse(
            JSON.parse(readFileSync(join(vault, 'access'), 'utf8')),
          );
          return pruned.brokers.length === 1 && pruned.brokers[0]?.pairing === undefined;
        }, 3_000),
      ).toBe(true);
    },
  );

  test.skipIf(!hasSwift)(
    'two brokers that admit and immediately drop connections back off instead of storming',
    async () => {
      const root = makeTempDir('sw-dev-storm-');
      const vault = join(root, 'vault');
      mkdirSync(vault);
      const portA = freePort();
      const portB = freePort();
      const service = makePingService(root);
      const cfgA = makeBrokerConfig(root, 'a', portA);
      const cfgB = makeBrokerConfig(root, 'b', portB);
      let brokerA = await startBroker(cfgA);
      let brokerB = await startBroker(cfgB);
      cleanups.push(() => brokerA.stop());
      cleanups.push(() => brokerB.stop());

      const proxyA = await startFaultProxy(portA);
      const proxyB = await startFaultProxy(portB);

      const agent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'desk',
          agentSocket: join(root, 'desk.sock'),
          brokers: [
            { id: 'a', url: `http://127.0.0.1:${portA}`, token: DESK_TOKEN },
            { id: 'b', url: `http://127.0.0.1:${portB}`, token: DESK_TOKEN },
          ],
          services: {
            bindings: [],
            grants: [],
            namespaces: ['owner.'],
            descriptors: [service.declPath],
          },
        }),
        undefined,
        undefined,
        { legacyAgentSocket: null },
      );
      cleanups.push(() => agent.stop());
      expect(
        await until(
          async () => (await agent.status()).lanes.every((l) => l.connected),
          5_000,
        ),
      ).toBe(true);

      const wire = createWireClient({ socketPath: agent.socketPath });
      cleanups.push(() => wire.close());

      const inv = await wire.devices.invite({ nodes: ['desk'] });
      if (inv.status !== 'invited') throw new Error(JSON.stringify(inv));
      const link = rewriteLinkUrls(inv.link, [
        [`http://127.0.0.1:${proxyA.port}`],
        [`http://127.0.0.1:${proxyB.port}`],
      ]);

      const client = driveSwift(await swiftDriverBinary(), vault);
      cleanups.push(() => client.stop());

      expect(await client.ask({ do: 'pair', link })).toMatchObject({ nodes: ['desk'] });
      expect(
        await client.ask({
          do: 'call',
          node: 'desk',
          service: 'owner.board',
          operation: 'ping',
        }),
      ).toMatchObject({ status: 200 });

      // Flip both proxies to admit-and-drop and restart brokers to kick off reconnect storm test.
      proxyA.state.mode = 'drop';
      proxyB.state.mode = 'drop';
      proxyA.state.conns = 0;
      proxyB.state.conns = 0;
      await brokerA.stop();
      await brokerB.stop();
      brokerA = await startBroker(cfgA);
      brokerB = await startBroker(cfgB);

      const startConns = proxyA.state.conns + proxyB.state.conns;
      await Bun.sleep(6_000);
      const attempts = proxyA.state.conns + proxyB.state.conns - startConns;

      // Without backoff this produced ~60-77 attempts; with backoff (one immediate switch + exponential pause)
      // 6 seconds sees only a handful of attempts.
      expect(attempts).toBeGreaterThanOrEqual(2);
      expect(attempts).toBeLessThanOrEqual(12);
    },
  );

  // Root writes past the permissions this test takes away, so only an ordinary user can run it.
  test.skipIf(process.getuid?.() === 0)(
    'unwritable revocation directory refuses revoke with reason instead of reporting revoked',
    async () => {
      const root = makeTempDir('sw-dev-ro-revoke-');
      const roDir = join(root, 'ro');
      mkdirSync(roDir, { mode: 0o700 });
      const storePath = join(roDir, 'revoked-devices.json');
      const id = `device-${'a'.repeat(20)}`;
      const store = new RevokedDeviceStore(storePath);

      chmodSync(roDir, 0o500);
      try {
        expect(() => store.queue(id, ['b'])).toThrow();
        // Repeated call while still unwritable must ALSO throw, never silently succeed.
        expect(() => store.queue(id, ['b'])).toThrow();
        expect(store.isRevoked(id)).toBe(true);
      } finally {
        chmodSync(roDir, 0o700);
      }

      // End-to-end through a real agent + local door when broker B is offline and socket dir is read-only.
      const portA = freePort();
      const portB = freePort();
      const service = makePingService(root);
      const brokerA = await startBroker(makeBrokerConfig(root, 'a', portA));
      cleanups.push(() => brokerA.stop());

      const sockDir = join(root, 'sockdir');
      mkdirSync(sockDir, { mode: 0o700 });
      cleanups.push(() => chmodSync(sockDir, 0o700));
      const agent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: 'desk',
          agentSocket: join(sockDir, 'desk.sock'),
          brokers: [
            { id: 'a', url: `http://127.0.0.1:${portA}`, token: DESK_TOKEN },
            { id: 'b', url: `http://127.0.0.1:${portB}`, token: DESK_TOKEN },
          ],
          services: {
            bindings: [],
            grants: [],
            namespaces: ['owner.'],
            descriptors: [service.declPath],
          },
        }),
        undefined,
        undefined,
        { legacyAgentSocket: null },
      );
      cleanups.push(() => agent.stop());
      await waitConnected(agent);

      const wire = createWireClient({ socketPath: agent.socketPath });
      cleanups.push(() => wire.close());

      chmodSync(sockDir, 0o500);
      const rev = await wire.devices.revoke({ device: id });
      expect(rev).toEqual({
        status: 'unavailable',
        unanswered: [
          expect.objectContaining({
            lane: 'b',
            reason: 'refused',
            detail: expect.stringContaining('pending revocations could not be written'),
          }),
        ],
      });
    },
  );

  test('damaged revoked-devices.json fails closed for all devices, leaves the file untouched, and surfaces damage in status and doctor', async () => {
    const root = makeTempDir('sw-dev-damaged-rev-');
    const portA = freePort();
    const portB = freePort();
    const service = makePingService(root);
    const brokerA = await startBroker(makeBrokerConfig(root, 'a', portA));
    cleanups.push(() => brokerA.stop());

    const agentSocket = join(root, 'desk.sock');
    const revokedFile = revokedDevicesPath(agentSocket);
    writeFileSync(revokedFile, '{ broken', { mode: 0o600 });

    // Unit-level fail-closed check.
    const directStore = new RevokedDeviceStore(revokedFile);
    expect(directStore.damage).not.toBeNull();
    expect(directStore.isRevoked(`device-${'c'.repeat(20)}`)).toBe(true);
    expect(() => directStore.queue(`device-${'d'.repeat(20)}`, ['b'])).toThrow();
    expect(readFileSync(revokedFile, 'utf8')).toBe('{ broken');

    // Full agent check: status and doctor report the damage, device calls are refused, revoke does not overwrite.
    const agent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'desk',
        agentSocket,
        brokers: [
          { id: 'a', url: `http://127.0.0.1:${portA}`, token: DESK_TOKEN },
          { id: 'b', url: `http://127.0.0.1:${portB}`, token: DESK_TOKEN },
        ],
        services: {
          bindings: [],
          grants: [],
          namespaces: ['owner.'],
          descriptors: [service.declPath],
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => agent.stop());
    await waitConnected(agent);

    const wire = createWireClient({ socketPath: agent.socketPath });
    cleanups.push(() => wire.close());

    const status = await wire.status();
    expect(status.devices?.damage).toBeTruthy();
    const checks = nodeChecks(status, '');
    expect(checks).toContainEqual(
      expect.objectContaining({
        code: 'devices.revocations',
        level: 'fail',
      }),
    );

    // Pair a legitimate device on broker A: calls to `desk` MUST still be refused while file is damaged.
    const inv = await wire.devices.invite({
      lane: 'a',
      url: `http://127.0.0.1:${portA}`,
    });
    if (inv.status !== 'invited') throw new Error(JSON.stringify(inv));
    const code = readPairingLink(inv.link).brokers[0]?.code ?? '';
    const identity = makeDeviceIdentity();
    const pairedPhone = await phone(portA, { code }, 'valid-token'.padEnd(43, 'v'), {
      identity,
    });
    cleanups.push(() => pairedPhone.close());
    expect(pairedPhone.welcomed).toBe(true);

    const callId = crypto.randomUUID();
    const answered = Promise.withResolvers<Record<string, unknown>>();
    const off = pairedPhone.client.on('service:result', (res) => {
      if (res.id === callId) answered.resolve(res.outcome);
    });
    pairedPhone.client.emit('service:call', {
      id: callId,
      from: identity.device,
      to: 'desk',
      device: true,
      service: 'owner.board',
      operation: 'ping',
      payload: '{}',
      timeoutMs: 5_000,
    });
    expect(await answered.promise.finally(off)).toMatchObject({
      status: 'failure',
      code: 'denied',
      refusal: 'policy',
      delivery: 'not-dispatched',
    });

    // Revoking while broker B is offline refuses without overwriting the damaged file.
    const rev = await wire.devices.revoke({ device: identity.device });
    expect(rev).toEqual({
      status: 'unavailable',
      unanswered: [
        expect.objectContaining({
          lane: 'b',
          reason: 'refused',
          detail: expect.stringContaining(
            'pending device revocations file cannot be read',
          ),
        }),
      ],
    });
    expect(readFileSync(revokedFile, 'utf8')).toBe('{ broken');
  });
});
