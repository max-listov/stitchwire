/**
 * Presence indexing and targeted single-node projection.
 *
 * `Registry` keeps a per-node socket index so `presence()`, `presenceOf()`, `serverFor()` and
 * `connectionsOf()` touch only the relevant sockets while preserving every tie-breaking rule of
 * the original roster scan. These unit tests verify exact parity against the original O(N×M) scan,
 * cleanup on duplicate attach and detach, and O(deg) visit counts (live broker E2E lives in
 * `test/broker-presence-e2e.test.ts`).
 */

import { describe, expect, test } from 'bun:test';
import type { NodeId, NodeZone } from '../packages/contracts/src/protocol/identity.ts';
import type { Departure } from '../packages/contracts/src/protocol/presence.ts';
import {
  fleetPresence,
  fleetStandingOf,
  nodePresence,
} from '../packages/runtime/src/broker/health.ts';
import {
  classifyDeparture,
  Registry,
  type RegistryPresence,
} from '../packages/runtime/src/broker/registry.ts';
import {
  type BrokerConfig,
  BrokerConfigSchema,
} from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';

type Connection = Parameters<Registry['attach']>[1];

const conn = (
  socketId: string,
  nodeId: NodeId,
  serves: boolean,
  version: string,
  since: string,
): Connection => ({ socketId, nodeId, serves, version, since });

/** Pre-index O(N×M) registry semantics kept here as an oracle for parity checks. */
class LegacyReferenceRegistry {
  private readonly known: Map<NodeId, NodeZone | null>;
  private readonly sockets = new Map<string, Connection>();
  private readonly departures = new Map<NodeId, Departure>();

  constructor(
    config: BrokerConfig,
    readonly observingSince: string,
  ) {
    this.known = new Map(config.nodes.map((node) => [node.id, node.zone ?? null]));
  }

  attach(socketId: string, entry: Connection): void {
    this.sockets.set(socketId, entry);
  }

  detach(socketId: string): Connection | undefined {
    const entry = this.sockets.get(socketId);
    this.sockets.delete(socketId);
    return entry;
  }

  recordDeparture(nodeId: NodeId, reason: string, at: string): void {
    this.departures.set(nodeId, { at, reason, kind: classifyDeparture(reason) });
  }

  serverFor(nodeId: NodeId): Connection | undefined {
    let best: Connection | undefined;
    for (const entry of this.sockets.values()) {
      if (entry.nodeId !== nodeId || !entry.serves) continue;
      if (best === undefined || entry.since >= best.since) best = entry;
    }
    return best;
  }

  connectionsOf(nodeId: NodeId): Connection[] {
    return [...this.sockets.values()].filter((entry) => entry.nodeId === nodeId);
  }

  presence(): RegistryPresence[] {
    return [...this.known.keys()].map((nodeId) => {
      const conns = this.connectionsOf(nodeId);
      const server = this.serverFor(nodeId);
      const first = conns.reduce<string | null>(
        (acc, entry) => (acc === null || entry.since < acc ? entry.since : acc),
        null,
      );
      return {
        nodeId,
        online: conns.length > 0,
        serves: server !== undefined,
        connections: conns.length,
        since: first,
        version: server?.version ?? conns[0]?.version ?? null,
        zone: this.known.get(nodeId) ?? null,
        country: server?.country ?? conns[0]?.country ?? null,
        departure: this.departures.get(nodeId) ?? null,
        observingSince: this.observingSince,
      };
    });
  }

  presenceOf(nodeId: NodeId): RegistryPresence | undefined {
    return this.presence().find((entry) => entry.nodeId === nodeId);
  }
}

function makeConfig(
  entries: ReadonlyArray<{ id: string; zone?: NodeZone }>,
): BrokerConfig {
  return BrokerConfigSchema.parse({
    nodes: entries.map(({ id, zone }, index) => ({
      id,
      tokenSha256s: [sha256(`token-${id}-${index}`.padEnd(40, 't'))],
      ...(zone === undefined ? {} : { zone }),
    })),
  });
}

function assertFullParity(
  registry: Registry,
  legacy: LegacyReferenceRegistry,
  stranded: ReadonlyMap<string, { version: string; at: string }>,
  nodeIds: readonly string[],
): void {
  expect(registry.presence()).toEqual(legacy.presence());
  const decoratedAll = fleetPresence(registry, stranded);
  expect(fleetStandingOf(decoratedAll).machines.map((machine) => machine.nodeId)).toEqual(
    decoratedAll.map((entry) => entry.nodeId),
  );

  for (const nodeId of nodeIds) {
    expect(registry.presenceOf(nodeId)).toEqual(legacy.presenceOf(nodeId));
    expect(registry.serverFor(nodeId)).toEqual(legacy.serverFor(nodeId));
    expect(registry.connectionsOf(nodeId)).toEqual(legacy.connectionsOf(nodeId));
    expect(nodePresence(registry, stranded, nodeId)).toEqual(
      decoratedAll.find((entry) => entry.nodeId === nodeId),
    );
  }
}

function createMirrored(entries: ReadonlyArray<{ id: string; zone?: NodeZone }>) {
  const config = makeConfig(entries);
  const registry = new Registry(config);
  const legacy = new LegacyReferenceRegistry(config, registry.observingSince);
  return {
    registry,
    legacy,
    attach(entry: Connection) {
      registry.attach(entry.socketId, entry);
      legacy.attach(entry.socketId, entry);
    },
    detach(socketId: string) {
      registry.detach(socketId);
      legacy.detach(socketId);
    },
    depart(nodeId: string, reason: string, at: string) {
      registry.recordDeparture(nodeId, reason, at);
      legacy.recordDeparture(nodeId, reason, at);
    },
  };
}

const OFFLINE_EMPTY = {
  online: false,
  serves: false,
  connections: 0,
  since: null,
  version: null,
};

describe('registry and fleet health presence parity', () => {
  test('matches legacy O(N×M) scan across mixed offline, stranded, overlapping serving and CLI states', () => {
    const roster: Array<{ id: string; zone?: NodeZone }> = [
      { id: 'offline-clean' },
      { id: 'offline-lost', zone: 'inner' },
      { id: 'offline-announced', zone: 'outer' },
      { id: 'offline-restart', zone: 'inner' },
      { id: 'offline-stranded', zone: 'inner' },
      { id: 'online-stranded-recovered', zone: 'inner' },
      { id: 'single-serving', zone: 'outer' },
      { id: 'serving-diff-asc', zone: 'inner' },
      { id: 'serving-diff-desc', zone: 'inner' },
      { id: 'serving-equal-since', zone: 'inner' },
      { id: 'cli-earlier-than-serving', zone: 'inner' },
      { id: 'cli-later-than-serving', zone: 'inner' },
      { id: 'cli-only', zone: 'inner' },
    ];
    const { registry, legacy, attach, depart } = createMirrored(roster);
    const stranded = new Map<string, { version: string; at: string }>([
      ['offline-stranded', { version: '0.10.0', at: '2026-12-03T01:00:00.000Z' }],
      ['online-stranded-recovered', { version: '0.9.0', at: '2026-12-03T00:30:00.000Z' }],
    ]);

    depart('offline-lost', 'ping timeout', '2026-12-03T01:10:00.000Z');
    depart(
      'offline-announced',
      'client namespace disconnect',
      '2026-12-03T01:15:00.000Z',
    );
    depart('offline-restart', 'server shutting down', '2026-12-03T01:20:00.000Z');
    depart('offline-stranded', 'transport close', '2026-12-03T01:05:00.000Z');

    const connections: Connection[] = [
      conn(
        's-recovered',
        'online-stranded-recovered',
        true,
        RELEASE_VERSION,
        '2026-12-03T02:00:00.000Z',
      ),
      conn(
        's-single',
        'single-serving',
        true,
        RELEASE_VERSION,
        '2026-12-03T02:01:00.000Z',
      ),
      // Overlapping serving sockets: ascending timestamps.
      conn('s-asc-1', 'serving-diff-asc', true, '0.11.0', '2026-12-03T02:02:00.000Z'),
      conn('s-asc-2', 'serving-diff-asc', true, '0.12.0', '2026-12-03T02:03:00.000Z'),
      // Overlapping serving sockets: descending timestamps (earlier insertion has newer `since`).
      conn('s-desc-1', 'serving-diff-desc', true, '0.14.0', '2026-12-03T02:05:00.000Z'),
      conn('s-desc-2', 'serving-diff-desc', true, '0.13.0', '2026-12-03T02:04:00.000Z'),
      // Overlapping serving sockets: EQUAL timestamps (later insertion must win).
      conn('s-eq-1', 'serving-equal-since', true, '0.15.0', '2026-12-03T02:06:00.000Z'),
      conn('s-eq-2', 'serving-equal-since', true, '0.16.0', '2026-12-03T02:06:00.000Z'),
      // Non-serving CLI earlier than serving socket.
      conn(
        's-cli-early',
        'cli-earlier-than-serving',
        false,
        '0.10.0',
        '2026-12-03T02:00:30.000Z',
      ),
      conn(
        's-srv-later',
        'cli-earlier-than-serving',
        true,
        '0.17.0',
        '2026-12-03T02:07:00.000Z',
      ),
      // Non-serving CLI later than serving socket.
      conn(
        's-srv-early',
        'cli-later-than-serving',
        true,
        '0.18.0',
        '2026-12-03T02:08:00.000Z',
      ),
      conn(
        's-cli-late',
        'cli-later-than-serving',
        false,
        '0.19.0',
        '2026-12-03T02:09:00.000Z',
      ),
      // Only non-serving CLI sockets inserted out of `since` order: `version` uses first inserted.
      conn('s-cli-only-1', 'cli-only', false, '0.20.1', '2026-12-03T02:11:00.000Z'),
      conn('s-cli-only-2', 'cli-only', false, '0.20.2', '2026-12-03T02:10:00.000Z'),
    ];
    for (const entry of connections) attach(entry);

    const ids = roster.map((entry) => entry.id);
    assertFullParity(registry, legacy, stranded, ids);

    // Explicit tie-breaking and ordering checks independent of the oracle.
    expect(registry.presence().map((row) => row.nodeId)).toEqual(ids);
    expect(registry.serverFor('serving-equal-since')?.socketId).toBe('s-eq-2');
    expect(registry.presenceOf('serving-equal-since')?.version).toBe('0.16.0');
    expect(registry.serverFor('serving-diff-desc')?.socketId).toBe('s-desc-1');
    expect(registry.presenceOf('serving-diff-desc')).toMatchObject({
      since: '2026-12-03T02:04:00.000Z',
      version: '0.14.0',
    });
    expect(registry.presenceOf('cli-earlier-than-serving')).toMatchObject({
      online: true,
      serves: true,
      connections: 2,
      since: '2026-12-03T02:00:30.000Z',
      version: '0.17.0',
    });
    expect(registry.presenceOf('cli-only')).toMatchObject({
      online: true,
      serves: false,
      connections: 2,
      since: '2026-12-03T02:10:00.000Z',
      version: '0.20.1',
    });
    expect(registry.serverFor('cli-only')).toBeUndefined();

    expect(nodePresence(registry, stranded, 'offline-stranded')).toMatchObject({
      online: false,
      version: '0.10.0',
      versionSeenAt: '2026-12-03T01:00:00.000Z',
    });
    expect(nodePresence(registry, stranded, 'online-stranded-recovered')).toMatchObject({
      online: true,
      version: RELEASE_VERSION,
      behind: null,
      versionSeenAt: '2026-12-03T02:00:00.000Z',
    });

    // Negative controls for unknown node ids.
    expect(registry.presenceOf('unknown-node')).toBeUndefined();
    expect(registry.serverFor('unknown-node')).toBeUndefined();
    expect(registry.connectionsOf('unknown-node')).toEqual([]);
    expect(nodePresence(registry, stranded, 'unknown-node')).toBeUndefined();
  });

  test('duplicate attach cleans up prior node index entry and detach leaves no ghost buckets', () => {
    const registry = new Registry(makeConfig([{ id: 'alpha' }, { id: 'bravo' }]));

    // Re-attaching the same socketId on a different node detaches it from alpha first.
    registry.attach(
      'sock-1',
      conn('sock-1', 'alpha', true, '1.0.0', '2026-12-03T03:00:00.000Z'),
    );
    registry.attach(
      'sock-1',
      conn('sock-1', 'bravo', true, '1.0.1', '2026-12-03T03:01:00.000Z'),
    );

    expect(registry.connectionsOf('alpha')).toEqual([]);
    expect(registry.serverFor('alpha')).toBeUndefined();
    expect(registry.presenceOf('alpha')).toMatchObject(OFFLINE_EMPTY);
    expect(registry.connectionsOf('bravo')).toHaveLength(1);
    expect(registry.serverFor('bravo')?.version).toBe('1.0.1');

    // Re-attaching the same socketId on the same node replaces rather than inflating connections.
    registry.attach(
      'sock-1',
      conn('sock-1', 'bravo', false, '1.0.2', '2026-12-03T03:02:00.000Z'),
    );
    expect(registry.presenceOf('bravo')).toMatchObject({
      online: true,
      serves: false,
      connections: 1,
      since: '2026-12-03T03:02:00.000Z',
      version: '1.0.2',
    });
    expect(registry.serverFor('bravo')).toBeUndefined();

    // Detaching once clears bravo completely; detaching unknown ids returns undefined.
    expect(registry.detach('sock-1')?.version).toBe('1.0.2');
    expect(registry.detach('sock-1')).toBeUndefined();
    expect(registry.detach('never-attached')).toBeUndefined();
    expect(registry.presenceOf('bravo')).toMatchObject(OFFLINE_EMPTY);

    // Re-attaching after the empty node bucket was deleted works cleanly.
    registry.attach(
      'sock-2',
      conn('sock-2', 'bravo', true, '1.0.3', '2026-12-03T03:03:00.000Z'),
    );
    expect(registry.presenceOf('bravo')).toMatchObject({
      online: true,
      serves: true,
      connections: 1,
      version: '1.0.3',
    });
  });

  test('stays in exact parity with legacy scan across churn bursts', () => {
    const roster = Array.from(
      { length: 12 },
      (_, index): { id: string; zone: NodeZone } => ({
        id: `node-${index}`,
        zone: index % 4 === 0 ? 'outer' : 'inner',
      }),
    );
    const { registry, legacy, attach, detach, depart } = createMirrored(roster);
    const stranded = new Map<string, { version: string; at: string }>([
      ['node-11', { version: '0.8.0', at: '2026-12-03T00:00:00.000Z' }],
    ]);
    const ids = roster.map((entry) => entry.id);

    const steps: Array<() => void> = [
      () => {
        for (let i = 0; i < 8; i += 1) {
          attach(
            conn(
              `srv-${i}`,
              `node-${i}`,
              true,
              RELEASE_VERSION,
              `2026-12-03T04:00:0${i}.000Z`,
            ),
          );
        }
      },
      () => {
        attach(
          conn('srv-0-overlap', 'node-0', true, '0.99.1', '2026-12-03T04:00:00.000Z'),
        );
        attach(conn('cli-0', 'node-0', false, '0.99.0', '2026-12-03T03:59:59.000Z'));
        attach(conn('cli-9-a', 'node-9', false, '0.98.1', '2026-12-03T04:01:02.000Z'));
        attach(conn('cli-9-b', 'node-9', false, '0.98.2', '2026-12-03T04:01:01.000Z'));
      },
      () => {
        depart('node-0', 'ping timeout', '2026-12-03T04:02:00.000Z');
        detach('srv-0-overlap');
        detach('cli-9-a');
      },
      () => {
        detach('cli-9-b');
        depart('node-9', 'client namespace disconnect', '2026-12-03T04:03:00.000Z');
      },
    ];

    for (const step of steps) {
      step();
      assertFullParity(registry, legacy, stranded, ids);
    }
  });

  test('presenceOf visits only the target node sockets and presence visits each socket once', () => {
    const roster = [
      ...Array.from({ length: 32 }, (_, index) => ({ id: `n${index}` })),
      { id: 'offline-node' },
    ];
    const registry = new Registry(makeConfig(roster));

    let visits = 0;
    for (let index = 0; index < 32; index += 1) {
      const nodeId = `n${index}`;
      registry.attach(`s-${index}`, {
        socketId: `s-${index}`,
        nodeId,
        version: RELEASE_VERSION,
        since: '2026-12-03T05:00:00.000Z',
        get serves(): boolean {
          visits += 1;
          return true;
        },
      });
    }

    visits = 0;
    expect(registry.presenceOf('n0')?.online).toBe(true);
    expect(visits).toBe(1);

    visits = 0;
    expect(registry.presenceOf('offline-node')?.online).toBe(false);
    expect(visits).toBe(0);

    visits = 0;
    expect(registry.presence()).toHaveLength(33);
    expect(visits).toBe(32);
  });
});
