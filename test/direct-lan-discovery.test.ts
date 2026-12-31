import { afterEach, describe, expect, test } from 'bun:test';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { join } from 'node:path';
import { createBoundedAdmission } from 'stitchkit/application';
import type { DirectEndpoint } from '../packages/contracts/src/protocol/direct.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import {
  DirectDiscovery,
  type OpenDiscoverySocket,
} from '../packages/runtime/src/direct/discovery.ts';
import {
  type DirectIdentity,
  loadOrCreateDirectIdentity,
} from '../packages/runtime/src/direct/identity.ts';
import { DirectManager } from '../packages/runtime/src/direct/manager.ts';
import {
  encodeDirectAdvertisement,
  encodeDirectQuery,
  readDirectPacket,
} from '../packages/runtime/src/direct/mdns-codec.ts';
import type { LocalInterface } from '../packages/runtime/src/direct/network.ts';
import { DirectPeersCache } from '../packages/runtime/src/direct/peers-cache.ts';
import { ExecutionAdmission } from '../packages/runtime/src/node/admission.ts';
import { SshTargetManager } from '../packages/runtime/src/node/ssh-target.ts';
import { ServiceExecutor } from '../packages/runtime/src/service/executor.ts';

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<unknown> | unknown> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  for (const dir of tempDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

async function waitFor(check: () => boolean, label: string): Promise<void> {
  // A ceiling on a hang, not a measured duration.
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (check()) return;
    await Bun.sleep(10);
  }
  throw new Error(`timed out waiting for: ${label}`);
}

/** One multicast network in memory: what a member sends, every member hears, itself included. */
function createNetwork() {
  const members = new Set<{
    address: string;
    onPacket: (packet: Buffer, from: string, port: number) => void;
  }>();
  const sent: Array<{ from: string; packet: Buffer }> = [];
  const deliver = (from: string, packet: Buffer, port = 5353): void => {
    sent.push({ from, packet });
    for (const member of [...members]) member.onPacket(packet, from, port);
  };
  const openAs =
    (as?: string): OpenDiscoverySocket =>
    async (address, onPacket) => {
      const member = { address, onPacket };
      members.add(member);
      return {
        send: (packet) => deliver(as ?? address, packet),
        close: (farewell) => {
          members.delete(member);
          if (farewell !== undefined) deliver(as ?? address, farewell);
        },
      };
    };
  return { members, sent, deliver, openAs };
}

const PRINT_A = 'a'.repeat(64);
const PRINT_B = 'b'.repeat(64);

const lan = (address: string): LocalInterface => ({
  address,
  family: 'IPv4',
  netmask: '255.255.255.0',
  internal: false,
});

describe('direct LAN discovery packets', () => {
  test('an advertisement and a query survive the wire, a goodbye names nobody', () => {
    const own = { certSha256: PRINT_A, port: 45_678, address: '192.168.1.5' };
    expect(readDirectPacket(encodeDirectAdvertisement(own))).toEqual({
      asksForPeers: false,
      instances: [{ certSha256: PRINT_A, port: 45_678 }],
    });
    expect(readDirectPacket(encodeDirectQuery())).toEqual({
      asksForPeers: true,
      instances: [],
    });
    expect(readDirectPacket(encodeDirectAdvertisement(own, true))).toBeNull();
  });

  test('truncated, looping and random packets are refused without throwing', () => {
    const whole = encodeDirectAdvertisement({
      certSha256: PRINT_A,
      port: 1,
      address: '10.0.0.1',
    });
    for (let length = 0; length < whole.length; length += 1)
      expect(readDirectPacket(whole.subarray(0, length))).toBeNull();
    const looping = Buffer.from([
      ...[0, 0, 0x84, 0, 0, 0, 0, 1, 0, 0, 0, 0],
      ...[0xc0, 12, 0, 33, 0, 1, 0, 0, 0, 9, 0, 0],
    ]);
    expect(readDirectPacket(looping)).toBeNull();
    // Damaged bytes inside a valid packet reach every branch of the reader.
    for (let at = 0; at < whole.length; at += 1) {
      for (const value of [0, 1, 0x3f, 0x40, 0xc0, 0xff]) {
        const damaged = Buffer.from(whole);
        damaged[at] = value;
        expect(() => readDirectPacket(damaged)).not.toThrow();
      }
    }
  });
});

describe('direct LAN discovery on a network', () => {
  const start = async (
    network: ReturnType<typeof createNetwork>,
    certSha256: string,
    address: string,
  ) => {
    const found: Array<{ certSha256: string; endpoint: DirectEndpoint }> = [];
    const discovery = new DirectDiscovery({
      certSha256,
      allowLoopback: false,
      readInterfaces: () => [lan(address)],
      onPeer: (print, endpoint) => found.push({ certSha256: print, endpoint }),
      openSocket: network.openAs(),
    });
    cleanups.push(() => discovery.stop());
    await discovery.listenOn([{ host: address, port: 7_000 }]);
    return { discovery, found };
  };

  test('the machine that was there first and the one that came later both learn the address', async () => {
    const network = createNetwork();
    const first = await start(network, PRINT_A, '192.168.1.5');
    const later = await start(network, PRINT_B, '192.168.1.6');
    await waitFor(() => first.found.length > 0, 'the first hears the announcement');
    await waitFor(() => later.found.length > 0, 'the later one gets an answer');
    expect(first.found[0]).toEqual({
      certSha256: PRINT_B,
      endpoint: { host: '192.168.1.6', port: 7_000 },
    });
    expect(later.found[0]).toEqual({
      certSha256: PRINT_A,
      endpoint: { host: '192.168.1.5', port: 7_000 },
    });
  });

  test('another subnet, another port and an address of somebody else are not believed', async () => {
    const network = createNetwork();
    const { found } = await start(network, PRINT_A, '192.168.1.5');
    const packet = encodeDirectAdvertisement({
      certSha256: PRINT_B,
      port: 9_000,
      address: '192.168.1.99',
    });
    network.deliver('192.168.2.7', packet);
    network.deliver('192.168.1.7', packet, 40_000);
    expect(found).toEqual([]);
    // The positive control: the same packet from this subnet, dialed at its sender and not at .99.
    network.deliver('192.168.1.7', packet);
    expect(found).toEqual([
      { certSha256: PRINT_B, endpoint: { host: '192.168.1.7', port: 9_000 } },
    ]);
  });

  test('many questions at once get one answer, and leaving says goodbye', async () => {
    const network = createNetwork();
    const { discovery } = await start(network, PRINT_A, '192.168.1.5');
    const own = () =>
      network.sent.filter(
        ({ from, packet }) =>
          from === '192.168.1.5' && readDirectPacket(packet)?.instances.length,
      ).length;
    // Both parts of the announcement are out, so what follows is an answer.
    await waitFor(() => own() === 2, 'the repeated announcement');
    for (let i = 0; i < 20; i += 1) network.deliver('192.168.1.9', encodeDirectQuery());
    await waitFor(() => own() === 3, 'the answer');
    await discovery.stop();
    expect(own()).toBe(3);
    const farewell = network.sent.at(-1)?.packet;
    expect(farewell && readDirectPacket(farewell)).toBeNull();
    expect(farewell?.includes(PRINT_A)).toBe(true);
    expect(network.members.size).toBe(0);
  });

  test('a network without multicast leaves the agent working', async () => {
    const discovery = new DirectDiscovery({
      certSha256: PRINT_A,
      allowLoopback: false,
      readInterfaces: () => [lan('192.168.1.5')],
      onPeer: () => {},
      openSocket: async () => {
        throw new Error('EADDRINUSE');
      },
    });
    cleanups.push(() => discovery.stop());
    await discovery.listenOn([{ host: '192.168.1.5', port: 7_000 }]);
    expect(() => discovery.query()).not.toThrow();
  });
});

describe('places found on the network beside the hints of a broker', () => {
  test('a found place is tried first, hides no hint, and is never written to the disk', () => {
    const dir = mkdtempSync('/tmp/sw-disc-');
    tempDirs.push(dir);
    const file = join(dir, 'peers.json');
    const cache = new DirectPeersCache(file);
    const hinted = { host: '192.168.1.6', port: 7_000 };
    const found = { host: '192.168.1.7', port: 8_000 };
    cache.update('beta', [hinted]);
    cache.discover('beta', found);
    expect(cache.candidates('beta')).toEqual([
      { endpoint: found, source: 'mdns' },
      { endpoint: hinted, source: 'broker' },
    ]);
    expect(readFileSync(file, 'utf8')).not.toContain(found.host);
    cache.forgetDiscovered();
    expect(cache.candidates('beta')).toEqual([{ endpoint: hinted, source: 'broker' }]);
  });

  test('a device that keeps changing its answer cannot keep us dialing', () => {
    const cache = new DirectPeersCache(null);
    const at = (port: number) => ({ host: '192.168.1.7', port });
    cache.recordFailure('beta', 0);
    cache.discover('beta', at(1), 0);
    expect(cache.backoffRemainingMs('beta', 0)).toBe(0);
    cache.recordFailure('beta', 0);
    cache.discover('beta', at(2), 1);
    expect(cache.backoffRemainingMs('beta', 1)).toBeGreaterThan(0);
    // The new place is remembered all the same: the next dial goes there.
    expect(cache.candidates('beta')[0]?.endpoint).toEqual(at(2));
  });
});

describe('two nodes that no broker ever introduced', () => {
  const node = (
    network: ReturnType<typeof createNetwork>,
    nodeId: string,
    identity: DirectIdentity,
    peers: Record<string, { certSha256: string }>,
    discovery: 'mdns' | 'off' = 'mdns',
    interfaces?: () => readonly LocalInterface[],
  ) => {
    const dir = mkdtempSync('/tmp/sw-disc-');
    tempDirs.push(dir);
    const certPath = join(dir, 'own.crt');
    const keyPath = join(dir, 'own.key');
    const cachePath = join(dir, 'peers.json');
    writeFileSync(certPath, identity.cert, { mode: 0o600 });
    writeFileSync(keyPath, identity.key, { mode: 0o600 });
    const config = NodeConfigSchema.parse({
      nodeId,
      agentSocket: join(dir, 'a.sock'),
      brokers: [{ id: 'p', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
      direct: {
        ...{ enabled: true, allowLoopback: true, discovery },
        // A test that changes the network follows interfaces; the others stay on loopback.
        ...(interfaces === undefined && { bind: ['127.0.0.1'] }),
        ...{ certPath, keyPath, peersCachePath: cachePath, peers },
      },
    });
    const manager = new DirectManager({
      getConfig: () => config,
      serviceExecutor: new ServiceExecutor(config.services, nodeId),
      streamAdmission: new ExecutionAdmission({ maxInflight: 4 }),
      streamConsumerSlots: createBoundedAdmission({
        policy: { global: { maxConcurrent: 4 } },
      }),
      sshTargets: new SshTargetManager(config),
      fleet: {
        currentSerial: () => null,
        bundleForPeer: () => null,
        adoptPeerBundle: () => false,
      },
      onAvailabilityChange: () => {},
      ...(interfaces !== undefined && { getInterfaces: interfaces }),
      openDiscoverySocket: network.openAs('127.0.0.1'),
      // The silent connection is asked at once instead of after two seconds of quiet.
      timing: { idleProbeAfterMs: 0 },
    });
    cleanups.push(() => manager.stop());
    return { manager, cachePath };
  };
  const identityOf = (name: string): DirectIdentity => {
    const dir = mkdtempSync('/tmp/sw-disc-');
    tempDirs.push(dir);
    return loadOrCreateDirectIdentity(join(dir, `${name}.crt`), join(dir, `${name}.key`));
  };

  test('find each other, connect by the pinned certificate, and status names the road', async () => {
    const network = createNetwork();
    const [a, b] = [identityOf('a'), identityOf('b')];
    const alpha = node(network, 'alpha', a, { beta: { certSha256: b.certSha256 } });
    const beta = node(network, 'beta', b, { alpha: { certSha256: a.certSha256 } });
    await Promise.all([alpha.manager.start(), beta.manager.start()]);
    const ready = (manager: DirectManager) =>
      manager.status().peers[0]?.state === 'ready';
    await waitFor(() => ready(alpha.manager) && ready(beta.manager), 'both lanes');
    const sources = [alpha, beta].map(({ manager }) => manager.status().peers[0]?.source);
    expect(sources).toContain('mdns');
    expect(existsSync(alpha.cachePath) || existsSync(beta.cachePath)).toBe(false);
  });

  test('a stranger that claims the certificate of a peer is dialed and refused', async () => {
    const network = createNetwork();
    const [a, b, rogue] = [identityOf('a'), identityOf('b'), identityOf('rogue')];
    const alpha = node(network, 'alpha', a, { beta: { certSha256: b.certSha256 } });
    const thief = node(network, 'thief', rogue, {}, 'off');
    await Promise.all([alpha.manager.start(), thief.manager.start()]);
    const port = thief.manager.listeningEndpoints[0]?.port ?? 0;
    network.deliver(
      '127.0.0.1',
      encodeDirectAdvertisement({
        ...{ certSha256: b.certSha256, port, address: '127.0.0.1' },
      }),
    );
    await waitFor(
      () => alpha.manager.status().peers[0]?.lastError === 'server-cert-mismatch',
      'the refusal',
    );
    expect(alpha.manager.readyLaneFor('beta')).toBeUndefined();
  });

  test('a peer that moved without a word is asked, dropped and found at its new place', async () => {
    const network = createNetwork();
    const [a, b] = [identityOf('a'), identityOf('b')];
    const alpha = node(network, 'alpha', a, { beta: { certSha256: b.certSha256 } });
    const beta = node(network, 'beta', b, { alpha: { certSha256: a.certSha256 } }, 'off');
    await Promise.all([alpha.manager.start(), beta.manager.start()]);
    const newPort = beta.manager.listeningEndpoints[0]?.port ?? 0;
    // The old place of beta: a road that later swallows everything and never says that it closed.
    let swallowed = false;
    const sockets: Socket[] = [];
    const oldRoad = createServer((inbound) => {
      const outbound = connect(newPort, '127.0.0.1');
      sockets.push(inbound, outbound);
      for (const [from, to] of [
        [inbound, outbound],
        [outbound, inbound],
      ] as const) {
        from.on('error', () => {});
        from.on('data', (bytes) => {
          if (!swallowed) to.write(bytes);
        });
      }
    });
    await new Promise<void>((resolve) => oldRoad.listen(0, '127.0.0.1', resolve));
    cleanups.push(() => {
      for (const socket of sockets) socket.destroy();
      oldRoad.close();
    });
    const address = oldRoad.address();
    const oldPort = address !== null && typeof address === 'object' ? address.port : 0;
    const say = (port: number) =>
      network.deliver(
        '127.0.0.1',
        encodeDirectAdvertisement({
          certSha256: b.certSha256,
          port,
          address: '127.0.0.1',
        }),
      );
    const peer = () => alpha.manager.status().peers[0];
    say(oldPort);
    await waitFor(() => peer()?.state === 'ready', 'the lane over the old road');
    expect(peer()?.endpoint?.port).toBe(oldPort);

    swallowed = true;
    say(newPort);
    await waitFor(
      () => peer()?.state === 'ready' && peer()?.endpoint?.port === newPort,
      'the lane at the new place',
    );
  });

  test('an address that leaves with a connection on it does not stop the next one from opening', async () => {
    const network = createNetwork();
    const [a, b] = [identityOf('a'), identityOf('b')];
    const alpha = node(network, 'alpha', a, { beta: { certSha256: b.certSha256 } });
    let interfaces: LocalInterface[] = [];
    const beta = node(
      network,
      'beta',
      b,
      { alpha: { certSha256: a.certSha256 } },
      'mdns',
      () => interfaces,
    );
    await Promise.all([alpha.manager.start(), beta.manager.start()]);
    await waitFor(() => beta.manager.status().peers[0]?.state === 'ready', 'the lane');
    const before = beta.manager.listeningEndpoints[0];

    // Loopback gives way to an address of a network this machine is not in: nothing can listen.
    interfaces = [lan('10.254.0.1')];
    let refreshed = false;
    void beta.manager.refreshNetwork().then(() => {
      refreshed = true;
    });
    await waitFor(() => refreshed, 'the refresh ends while the old connection is open');
    expect(beta.manager.listeningEndpoints).toEqual([]);

    interfaces = [];
    await beta.manager.refreshNetwork();
    expect(beta.manager.listeningEndpoints[0]?.host).toBe('127.0.0.1');
    expect(beta.manager.listeningEndpoints[0]?.port).not.toBe(before?.port);
  });

  test('discovery off opens no socket and finds nobody', async () => {
    const network = createNetwork();
    const [a, b] = [identityOf('a'), identityOf('b')];
    const alpha = node(
      network,
      'alpha',
      a,
      { beta: { certSha256: b.certSha256 } },
      'off',
    );
    const beta = node(network, 'beta', b, { alpha: { certSha256: a.certSha256 } }, 'off');
    await Promise.all([alpha.manager.start(), beta.manager.start()]);
    expect(network.members.size).toBe(0);
    expect(alpha.manager.status().peers[0]?.endpoint).toBeNull();
  });
});
