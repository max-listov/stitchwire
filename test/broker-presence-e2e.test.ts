/**
 * Live broker end-to-end presence tests: `node:presence`, inner/outer `nodes:list`, `/health` and
 * withheld `/health` stay identical across connect, overlapping connections, disconnect and
 * stranded version refusal.
 */

import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRealtimeClient } from 'stitchkit';
import { BrokerHealthWithheldSchema } from '../packages/contracts/src/protocol/broker-health.ts';
import type { Presence } from '../packages/contracts/src/protocol/presence.ts';
import { WIRE_PROTOCOL_VERSION } from '../packages/contracts/src/protocol/protocol-version.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import { fleetStandingOf } from '../packages/runtime/src/broker/health.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import { RAW_REQUEST_TIMEOUT_MS } from './raw-lane.ts';
import { brokerHealth, freePort, settle, until } from './support.ts';

describe('live broker presence announcements, nodes:list and /health agreement', () => {
  const port = freePort();
  const root = mkdtempSync(join(tmpdir(), 'wire-broker-presence-'));
  const tokens = {
    hub: 'hub-presence-token'.padEnd(40, 'h'),
    worker: 'worker-presence-token'.padEnd(40, 'w'),
    edge: 'edge-presence-token'.padEnd(40, 'e'),
    stale: 'stale-presence-token'.padEnd(40, 's'),
    ghost: 'ghost-presence-token'.padEnd(40, 'g'),
  };
  const requestTimeout = { timeoutMs: RAW_REQUEST_TIMEOUT_MS };

  type WireClient = ReturnType<
    typeof createRealtimeClient<
      typeof wireContract.serverToClient,
      typeof wireContract.clientToServer
    >
  >;
  const openClients: WireClient[] = [];
  let broker: Awaited<ReturnType<typeof startBroker>>;

  async function dial(nodeId: keyof typeof tokens, serves: boolean): Promise<WireClient> {
    const client = createRealtimeClient(wireContract, {
      url: `http://127.0.0.1:${port}`,
      peers: { client: loadLanePeer },
      auth: () => ({
        nodeId,
        token: tokens[nodeId],
        serves,
        version: RELEASE_VERSION,
        protocolVersion: WIRE_PROTOCOL_VERSION,
      }),
      withCredentials: false,
      transports: ['websocket'],
    });
    client.connect();
    if (!(await until(() => client.connected)))
      throw new Error(`lane '${nodeId}' never connected`);
    openClients.push(client);
    return client;
  }

  beforeAll(async () => {
    broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath: join(root, 'audit.jsonl'),
        nodes: [
          { id: 'hub', tokenSha256s: [sha256(tokens.hub)], zone: 'inner' },
          { id: 'worker', tokenSha256s: [sha256(tokens.worker)], zone: 'inner' },
          { id: 'edge', tokenSha256s: [sha256(tokens.edge)], zone: 'outer' },
          { id: 'stale', tokenSha256s: [sha256(tokens.stale)], zone: 'inner' },
          { id: 'ghost', tokenSha256s: [sha256(tokens.ghost)], zone: 'inner' },
        ],
      }),
    );
  });

  afterAll(async () => {
    for (const client of openClients) client.disconnect();
    await broker?.stop();
    rmSync(root, { recursive: true, force: true });
  });

  test('node:presence, inner/outer nodes:list and /health stay identical across connect, overlap, disconnect and stranded refusal', async () => {
    const hub = await dial('hub', true);
    const edge = await dial('edge', true);
    const heardByInner: Presence[] = [];
    const heardByOuter: Presence[] = [];
    hub.on('node:presence', (row) => heardByInner.push(row));
    edge.on('node:presence', (row) => heardByOuter.push(row));

    const workerEvents = () => heardByInner.filter((row) => row.nodeId === 'worker');

    const workerCli = await dial('worker', false);
    expect(
      await until(() =>
        workerEvents().some((row) => row.online && !row.serves && row.connections === 1),
      ),
    ).toBe(true);

    const workerSrv1 = await dial('worker', true);
    expect(
      await until(() =>
        workerEvents().some((row) => row.online && row.serves && row.connections === 2),
      ),
    ).toBe(true);

    const workerSrv2 = await dial('worker', true);
    expect(
      await until(() =>
        workerEvents().some((row) => row.online && row.serves && row.connections === 3),
      ),
    ).toBe(true);

    const [innerListLive, outerListLive, healthLive] = await Promise.all([
      hub.request('nodes:list', requestTimeout),
      edge.request('nodes:list', requestTimeout),
      brokerHealth(port),
    ]);
    expect(innerListLive).toEqual(healthLive.nodes);
    expect(outerListLive).toEqual(
      healthLive.nodes.filter((row) => row.nodeId === 'edge'),
    );
    expect(healthLive.fleet).toEqual(fleetStandingOf(healthLive.nodes));
    expect(workerEvents().at(-1)).toEqual(
      healthLive.nodes.find((row) => row.nodeId === 'worker'),
    );

    workerSrv1.disconnect();
    workerSrv2.disconnect();
    workerCli.disconnect();
    expect(
      await until(() => {
        const latest = workerEvents().at(-1);
        return (
          latest !== undefined &&
          !latest.online &&
          !latest.serves &&
          latest.connections === 0
        );
      }),
    ).toBe(true);

    // Refuse a stale version and confirm stranded state agrees across every reader.
    const stale = createRealtimeClient(wireContract, {
      url: `http://127.0.0.1:${port}`,
      peers: { client: loadLanePeer },
      auth: () => ({
        nodeId: 'stale',
        token: tokens.stale,
        serves: true,
        version: '0.9.0',
      }),
      withCredentials: false,
      transports: ['websocket'],
      reconnectionDelay: 50,
      reconnectionDelayMax: 50,
      onRejected: () => {},
      onConnectError: () => {},
    });
    stale.connect();
    expect(
      await until(async () => {
        const row = (await brokerHealth(port)).nodes.find(
          (entry) => entry.nodeId === 'stale',
        );
        return row?.version === '0.9.0';
      }),
    ).toBe(true);
    stale.disconnect();

    const [innerListAfter, outerListAfter, healthAfter] = await Promise.all([
      hub.request('nodes:list', requestTimeout),
      edge.request('nodes:list', requestTimeout),
      brokerHealth(port),
    ]);
    expect(innerListAfter).toEqual(healthAfter.nodes);
    expect(outerListAfter).toEqual(
      healthAfter.nodes.filter((row) => row.nodeId === 'edge'),
    );
    expect(healthAfter.fleet).toEqual(fleetStandingOf(healthAfter.nodes));
    expect(healthAfter.nodes.find((row) => row.nodeId === 'worker')).toEqual(
      workerEvents().at(-1),
    );
    expect(healthAfter.nodes.find((row) => row.nodeId === 'stale')).toMatchObject({
      online: false,
      version: '0.9.0',
      behind: 'major',
    });
    expect(healthAfter.nodes.find((row) => row.nodeId === 'ghost')).toMatchObject({
      online: false,
      version: null,
      behind: null,
      versionSeenAt: null,
      departure: null,
    });

    // Negative control: outer node never receives presence announcements.
    await settle();
    expect(heardByOuter).toEqual([]);

    // Withheld /health returns liveness/release/edition directly without exposing the roster.
    const relayedResponse = await fetch(`http://127.0.0.1:${port}/health`, {
      headers: { 'x-forwarded-for': '203.0.113.9' },
    });
    const relayedText = await relayedResponse.text();
    expect(BrokerHealthWithheldSchema.parse(JSON.parse(relayedText))).toEqual({
      ok: true,
      withheld: true,
      brokerVersion: RELEASE_VERSION,
      fleet: { latest: RELEASE_VERSION },
      bundle: { serial: null },
    });
    expect(relayedText).not.toContain('worker');
    expect(relayedText).not.toContain('ghost');
  });
});
