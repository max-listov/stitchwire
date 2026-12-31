import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { createRealtimeClient } from 'stitchkit';
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import type { Presence } from '../packages/contracts/src/protocol/presence.ts';
import { WIRE_PROTOCOL_VERSION } from '../packages/contracts/src/protocol/protocol-version.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import { StatusResultSchema } from '../packages/local-client/src/status-readers.ts';
import { lookupPeerCountry } from '../packages/runtime/src/broker/country.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { mergePresence } from '../packages/runtime/src/node/presence.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import { RAW_REQUEST_TIMEOUT_MS } from './raw-lane.ts';
import { brokerHealth, freePort, until } from './support.ts';

/** Public IPs belonging to well-known allocations in the offline PDDL server-country DB. */
const PUBLIC_DE_IP = '193.99.144.80';
const PUBLIC_US_IP = '8.8.8.8';

function samplePresence(overrides: Partial<Presence> = {}): Presence {
  return {
    nodeId: 'alpha',
    online: true,
    serves: true,
    connections: 1,
    since: '2026-12-30T00:00:00.000Z',
    version: RELEASE_VERSION,
    behind: null,
    versionSeenAt: '2026-12-30T00:00:00.000Z',
    departure: null,
    zone: 'inner',
    country: null,
    observingSince: '2026-12-30T00:00:00.000Z',
    ...overrides,
  };
}

describe('broker-observed node country in presence and client status', () => {
  test('lookupPeerCountry resolves public IPs offline, returns null for private/loopback/non-IP inputs without DNS', async () => {
    expect(await lookupPeerCountry(PUBLIC_DE_IP)).toBe('DE');
    expect(await lookupPeerCountry(PUBLIC_US_IP)).toBe('US');
    expect(await lookupPeerCountry('127.0.0.1')).toBeNull();
    expect(await lookupPeerCountry('::1')).toBeNull();
    expect(await lookupPeerCountry('10.0.0.5')).toBeNull();
    expect(await lookupPeerCountry('192.168.1.42')).toBeNull();
    expect(await lookupPeerCountry('172.16.4.10')).toBeNull();
    expect(await lookupPeerCountry('100.64.0.1')).toBeNull();
    expect(await lookupPeerCountry(null)).toBeNull();
    expect(await lookupPeerCountry('')).toBeNull();
    // Hostnames must never trigger DNS lookups; non-IP inputs return null immediately.
    expect(await lookupPeerCountry('example.com')).toBeNull();
  });

  test('mergePresence combines country across brokers: one country + null wins, conflicting countries become null', () => {
    expect(
      mergePresence(samplePresence({ country: 'DE' }), samplePresence({ country: null }))
        .country,
    ).toBe('DE');
    expect(
      mergePresence(samplePresence({ country: null }), samplePresence({ country: 'DE' }))
        .country,
    ).toBe('DE');
    expect(
      mergePresence(samplePresence({ country: 'DE' }), samplePresence({ country: 'DE' }))
        .country,
    ).toBe('DE');
    expect(
      mergePresence(samplePresence({ country: 'DE' }), samplePresence({ country: 'US' }))
        .country,
    ).toBeNull();
    expect(
      mergePresence(samplePresence({ country: null }), samplePresence({ country: null }))
        .country,
    ).toBeNull();
    expect(
      mergePresence(
        samplePresence({ country: 'DE' }),
        samplePresence({ country: undefined }),
      ).country,
    ).toBe('DE');
  });

  test('broker attributes country from peerAddress without leaking IPs, preserves it offline, omits it for protocol-1 peers and restricts outer nodes to their own row', async () => {
    const dir = mkdtempSync('/tmp/sw-node-country-');
    const port = freePort();
    const tokens = {
      reader: 'r'.repeat(40),
      pub: 'p'.repeat(40),
      nat: 'n'.repeat(40),
      local: 'l'.repeat(40),
      edge: 'e'.repeat(40),
      legacy: 'g'.repeat(40),
      never: 'v'.repeat(40),
    };

    const broker = await startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port,
        auditPath: join(dir, 'audit.jsonl'),
        nodes: [
          { id: 'reader', tokenSha256s: [sha256(tokens.reader)], zone: 'inner' },
          { id: 'pub', tokenSha256s: [sha256(tokens.pub)], zone: 'inner' },
          { id: 'nat', tokenSha256s: [sha256(tokens.nat)], zone: 'inner' },
          { id: 'local', tokenSha256s: [sha256(tokens.local)], zone: 'inner' },
          { id: 'edge', tokenSha256s: [sha256(tokens.edge)], zone: 'outer' },
          { id: 'legacy', tokenSha256s: [sha256(tokens.legacy)], zone: 'inner' },
          { id: 'never', tokenSha256s: [sha256(tokens.never)], zone: 'inner' },
        ],
      }),
    );

    const readerSock = join(dir, 'reader.sock');
    const reader = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        serves: false,
        agentSocket: readerSock,
        brokers: [{ id: 'b1', url: `http://127.0.0.1:${port}`, token: tokens.reader }],
      }),
    );

    const rawClients: Array<{ disconnect(): void }> = [];
    const dialPeer = async (
      nodeId: keyof typeof tokens,
      options: { forwardedFor?: string; protocolVersion?: number } = {},
    ) => {
      const client = createRealtimeClient(wireContract, {
        url: `http://127.0.0.1:${port}`,
        peers: { client: loadLanePeer },
        auth: () => ({
          nodeId,
          token: tokens[nodeId],
          serves: true,
          version: RELEASE_VERSION,
          protocolVersion: options.protocolVersion ?? WIRE_PROTOCOL_VERSION,
        }),
        extraHeaders:
          options.forwardedFor === undefined
            ? undefined
            : { 'x-forwarded-for': options.forwardedFor },
        withCredentials: false,
        transports: ['websocket'],
      });
      client.connect();
      if (!(await until(() => client.connected, 10_000))) {
        throw new Error(`peer '${nodeId}' never connected`);
      }
      rawClients.push(client);
      return client;
    };

    try {
      const legacyEvents: Presence[] = [];
      const legacyPeer = await dialPeer('legacy', {
        protocolVersion: 1,
        forwardedFor: PUBLIC_US_IP,
      });
      legacyPeer.on('node:presence', (row) => legacyEvents.push(row));

      const pubPeer = await dialPeer('pub', { forwardedFor: PUBLIC_DE_IP });
      await dialPeer('nat', { forwardedFor: '192.168.1.42' });
      await dialPeer('local');
      const edgePeer = await dialPeer('edge', { forwardedFor: PUBLIC_DE_IP });
      const edgeEvents: Presence[] = [];
      edgePeer.on('node:presence', (row) => edgeEvents.push(row));

      const wireClient = createWireClient({ socketPath: readerSock });
      expect(
        await until(async () => {
          const st = await wireClient.status();
          const byId = new Map(st.nodes.map((n) => [n.nodeId, n]));
          return (
            st.connected &&
            byId.get('pub')?.online === true &&
            byId.get('nat')?.online === true &&
            byId.get('local')?.online === true &&
            byId.get('edge')?.online === true &&
            byId.get('legacy')?.online === true
          );
        }, 10_000),
      ).toBe(true);

      const status = await wireClient.status();
      const byId = new Map(status.nodes.map((n) => [n.nodeId, n]));
      expect(byId.get('pub')?.country).toBe('DE');
      expect(byId.get('nat')?.country).toBeNull();
      expect(byId.get('local')?.country).toBeNull();
      expect(byId.get('edge')?.country).toBe('DE');
      expect(byId.get('legacy')?.country).toBe('US');
      expect(byId.get('never')?.country).toBeNull();

      // Raw IP addresses must never leak into client status or broker /health.
      const statusText = JSON.stringify(status);
      const health = await brokerHealth(port);
      const healthText = JSON.stringify(health);
      for (const ip of [PUBLIC_DE_IP, PUBLIC_US_IP, '192.168.1.42']) {
        expect(statusText).not.toContain(ip);
        expect(healthText).not.toContain(ip);
      }

      // Protocol-1 (0.70.0) node receives neither `country` in `nodes:list` nor in `node:presence`.
      const legacyList = await legacyPeer.request('nodes:list', {
        timeoutMs: RAW_REQUEST_TIMEOUT_MS,
      });
      expect(legacyList.length).toBeGreaterThanOrEqual(6);
      for (const row of legacyList) {
        expect('country' in row).toBe(false);
      }
      expect(legacyEvents.length).toBeGreaterThan(0);
      for (const row of legacyEvents) {
        expect('country' in row).toBe(false);
      }

      // Outer node sees only its own row and never another node's row or presence broadcast.
      const edgeList = await edgePeer.request('nodes:list', {
        timeoutMs: RAW_REQUEST_TIMEOUT_MS,
      });
      expect(edgeList.map((row) => row.nodeId)).toEqual(['edge']);
      expect(edgeList[0]?.country).toBe('DE');

      // Disconnected node retains its last observed country until reconnect or broker restart.
      pubPeer.disconnect();
      expect(
        await until(async () => {
          const st = await wireClient.status();
          return st.nodes.find((n) => n.nodeId === 'pub')?.online === false;
        }, 10_000),
      ).toBe(true);
      const afterDisconnect = await wireClient.status();
      expect(afterDisconnect.nodes.find((n) => n.nodeId === 'pub')).toMatchObject({
        online: false,
        country: 'DE',
      });
      // Outer node heard zero foreign disconnect presence notices.
      expect(edgeEvents.every((row) => row.nodeId === 'edge')).toBe(true);

      // Forward-compatible client reader parses live status cleanly with `country`.
      const parsed = StatusResultSchema.parse(afterDisconnect);
      expect(parsed.nodes.find((n) => n.nodeId === 'pub')?.country).toBe('DE');
      // Pre-country strict reader shape with `.strip()` (0.41.0 contract) ignores additive `country`.
      const LegacyReaderNode = z
        .object({
          nodeId: z.string(),
          online: z.boolean(),
          serves: z.boolean(),
          connections: z.number(),
        })
        .strip();
      expect(LegacyReaderNode.parse(byId.get('pub'))).toEqual({
        nodeId: 'pub',
        online: true,
        serves: true,
        connections: 1,
      });
    } finally {
      for (const client of rawClients) client.disconnect();
      await reader.stop();
      await broker.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('multi-broker agent merges country across two brokers (country+null -> country, conflict -> null)', async () => {
    const dir = mkdtempSync('/tmp/sw-multi-country-');
    const portA = freePort();
    const portB = freePort();
    const tokens = {
      reader: 'r'.repeat(40),
      agreed: 'a'.repeat(40),
      conflict: 'f'.repeat(40),
    };
    const makeBroker = (port: number, name: string) =>
      startBroker(
        BrokerConfigSchema.parse({
          host: '127.0.0.1',
          port,
          auditPath: join(dir, `${name}.jsonl`),
          nodes: [
            { id: 'reader', tokenSha256s: [sha256(tokens.reader)] },
            { id: 'agreed', tokenSha256s: [sha256(tokens.agreed)] },
            { id: 'conflict', tokenSha256s: [sha256(tokens.conflict)] },
          ],
        }),
      );
    const brokerA = await makeBroker(portA, 'a');
    const brokerB = await makeBroker(portB, 'b');

    const readerSock = join(dir, 'reader.sock');
    const reader = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        serves: false,
        agentSocket: readerSock,
        brokers: [
          { id: 'a', url: `http://127.0.0.1:${portA}`, token: tokens.reader },
          { id: 'b', url: `http://127.0.0.1:${portB}`, token: tokens.reader },
        ],
      }),
    );

    const peers: Array<{ disconnect(): void }> = [];
    const dialTo = async (
      port: number,
      nodeId: keyof typeof tokens,
      forwardedFor?: string,
    ) => {
      const client = createRealtimeClient(wireContract, {
        url: `http://127.0.0.1:${port}`,
        peers: { client: loadLanePeer },
        auth: () => ({
          nodeId,
          token: tokens[nodeId],
          serves: true,
          version: RELEASE_VERSION,
          protocolVersion: WIRE_PROTOCOL_VERSION,
        }),
        extraHeaders:
          forwardedFor === undefined ? undefined : { 'x-forwarded-for': forwardedFor },
        withCredentials: false,
        transports: ['websocket'],
      });
      client.connect();
      if (!(await until(() => client.connected, 10_000))) {
        throw new Error(`peer '${nodeId}' never connected to ${port}`);
      }
      peers.push(client);
    };

    try {
      // `agreed`: DE on broker A, private (null) on broker B -> merged 'DE'.
      await dialTo(portA, 'agreed', PUBLIC_DE_IP);
      await dialTo(portB, 'agreed', '192.168.10.2');
      // `conflict`: DE on broker A, US on broker B -> merged null.
      await dialTo(portA, 'conflict', PUBLIC_DE_IP);
      await dialTo(portB, 'conflict', PUBLIC_US_IP);

      const client = createWireClient({ socketPath: readerSock });
      expect(
        await until(async () => {
          const st = await client.status();
          const agreed = st.nodes.find((n) => n.nodeId === 'agreed');
          const conflict = st.nodes.find((n) => n.nodeId === 'conflict');
          return (
            st.lanes.every((l) => l.connected) &&
            agreed?.connections === 2 &&
            conflict?.connections === 2
          );
        }, 10_000),
      ).toBe(true);

      const st = await client.status();
      expect(st.nodes.find((n) => n.nodeId === 'agreed')?.country).toBe('DE');
      expect(st.nodes.find((n) => n.nodeId === 'conflict')?.country).toBeNull();
    } finally {
      for (const peer of peers) peer.disconnect();
      await reader.stop();
      await brokerA.stop();
      await brokerB.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
