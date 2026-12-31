import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { FLEET_BUNDLE_FORMAT } from '../packages/contracts/src/fleet/bundle.ts';
import {
  FleetKeptManifestSchema,
  FleetManifestSchema,
} from '../packages/contracts/src/fleet/manifest.ts';
import { BrokerHealthSchema } from '../packages/local-client/src/status-readers.ts';
import { isLoopbackHost, peerAddress } from '../packages/runtime/src/broker/handshake.ts';
import { Registry } from '../packages/runtime/src/broker/registry.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { inspectConfig } from '../packages/runtime/src/config/inspect.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { openBundle } from '../packages/runtime/src/fleet/bundle.ts';
import {
  applyBrokerTables,
  brokerTablesOf,
  nodeTables,
  sameTables,
} from '../packages/runtime/src/fleet/projection.ts';
import {
  generateSigningKey,
  publicKeyOf,
  signDocument,
} from '../packages/runtime/src/fleet/signature.ts';
import { ServiceGrantRegistry } from '../packages/runtime/src/service/grant-registry.ts';

/*
 * The zone of a node as written: the manifest refuses a line that would make an outer node a caller
 * or a reader of others, a broker configuration refuses the same lines in its own tables, and the
 * projection carries each member's zone onto the broker's roster.
 */

const members = {
  hub: { copy: 'full', zone: 'inner' },
  edge: { copy: 'own', zone: 'outer' },
} as const;

const issues = (value: unknown): string[] => {
  const parsed = FleetManifestSchema.safeParse(value);
  return parsed.success ? [] : parsed.error.issues.map((issue) => issue.message);
};

describe('a manifest states each member zone and holds outer members to it', () => {
  test('a manifest where the outer node only produces and answers is accepted', () => {
    expect(
      issues({
        version: 1,
        members,
        access: [{ from: 'hub', to: 'edge', commands: ['follow'], stream: true }],
        topicNamespaces: {
          'owner.edge.': { producer: 'edge', subscribers: ['hub'], maxTopics: 4 },
        },
      }),
    ).toEqual([]);
  });

  test('a member without a zone is refused rather than read as inner', () => {
    expect(
      issues({ version: 1, members: { hub: { copy: 'full' } }, access: [] }).length,
    ).toBeGreaterThan(0);
  });

  test('an outer member that keeps the whole manifest is refused', () => {
    expect(
      issues({
        version: 1,
        members: { edge: { copy: 'full', zone: 'outer' } },
        access: [],
      }),
    ).toEqual(["an outer member keeps only its own part ('copy: own')"]);
  });

  test('a grant from an outer node is refused, whatever it grants', () => {
    for (const grant of [{ commands: ['status'] }, { peer: true }, { stream: true }])
      expect(
        issues({ version: 1, members, access: [{ from: 'edge', to: 'hub', ...grant }] }),
      ).toEqual(["'edge' is an outer node: it answers calls and is granted none"]);
  });

  test("an outer node reading another node's topic or namespace is refused", () => {
    expect(
      issues({
        version: 1,
        members,
        access: [],
        topics: {
          'hub.status': { producer: 'hub', subscribers: ['edge'], delivery: 'ordered' },
        },
        topicNamespaces: {
          'owner.hub.': { producer: 'hub', subscribers: ['edge'], maxTopics: 4 },
        },
      }),
    ).toEqual([
      "'edge' is an outer node: it reads only what it produces",
      "'edge' is an outer node: it reads only what it produces",
    ]);
  });
});

describe('a broker configuration holds its outer nodes to their zone', () => {
  const nodes = [
    { id: 'hub', tokenSha256s: [sha256('h'.repeat(40))], zone: 'inner' },
    { id: 'edge', tokenSha256s: [sha256('e'.repeat(40))], zone: 'outer' },
  ];
  const refusal = (fields: Record<string, unknown>): string[] => {
    const parsed = BrokerConfigSchema.safeParse({ nodes, ...fields });
    return parsed.success ? [] : parsed.error.issues.map((issue) => issue.message);
  };

  test('the tables an outer node may have pass; every caller or reader grant to it is refused', () => {
    expect(
      refusal({
        capabilities: { edge: [{ operation: 'publish', targets: ['edge'] }] },
        commandGrants: [{ caller: 'hub', targets: ['edge'], command: 'follow' }],
      }),
    ).toEqual([]);
    expect(
      refusal({
        commandGrants: [{ caller: 'edge', targets: ['hub'], command: 'status' }],
      }),
    ).toEqual(["'edge' is an outer node: it is granted no calls"]);
    expect(
      refusal({
        serviceGrants: [
          {
            caller: 'edge',
            target: 'hub',
            service: 'owner.window',
            scope: { kind: 'service-read' },
          },
        ],
      }),
    ).toEqual(["'edge' is an outer node: it is granted no calls"]);
    expect(
      refusal({ capabilities: { edge: [{ operation: 'peer', targets: ['*'] }] } }),
    ).toEqual(["'edge' is an outer node: it is granted no calls"]);
    expect(
      refusal({ capabilities: { edge: [{ operation: 'subscribe', targets: ['hub'] }] } }),
    ).toEqual(["'edge' is an outer node: it reads only what it produces"]);
    expect(
      refusal({ capabilities: { edge: [{ operation: 'publish', targets: ['hub'] }] } }),
    ).toEqual(["'edge' is an outer node: it publishes only its own topics"]);
  });

  test('a roster that states no zone serves the node as inner and says it states none', () => {
    const registry = new Registry(
      BrokerConfigSchema.parse({
        nodes: [{ id: 'old', tokenSha256s: ['a'.repeat(64)] }],
      }),
    );
    expect(registry.zoneOf('old')).toBeNull();
    expect(registry.outerRefusal('old', 'call another node')).toBeNull();
    expect(registry.presence()[0]?.zone).toBeNull();
  });

  test('the registry refuses an outer node every operation but its own publishing and reading', () => {
    const registry = new Registry(
      BrokerConfigSchema.parse({
        nodes,
        capabilities: { edge: [{ operation: 'publish', targets: ['edge'] }] },
      }),
    );
    expect(registry.mayPerform('publish', 'edge', 'edge')).toBe(true);
    expect(registry.mayPerform('peer', 'edge', 'hub')).toBe(false);
    expect(registry.mayInvokeCommand('edge', 'hub', 'status')).toBe(false);
    expect(registry.outerRefusal('edge', 'call another node')).toBe(
      'edge is an outer node: it answers calls and may not call another node',
    );
  });
});

describe('the edition writes each member zone onto the broker roster', () => {
  const manifest = FleetManifestSchema.parse({ version: 1, members, access: [] });
  const config = {
    nodes: [
      { id: 'hub', tokenSha256s: ['a'.repeat(64)] },
      { id: 'edge', tokenSha256s: ['b'.repeat(64)], zone: 'inner' },
      { id: 'local', tokenSha256s: ['c'.repeat(64)], zone: 'outer' },
    ],
  };

  test('members take the manifest zone; a node the manifest does not name keeps its own', () => {
    const projected = BrokerConfigSchema.parse(applyBrokerTables(config, manifest));
    expect(
      Object.fromEntries(projected.nodes.map((node) => [node.id, node.zone])),
    ).toEqual({
      hub: 'inner',
      edge: 'outer',
      local: 'outer',
    });
  });

  test('a roster whose zones differ from the edition is a difference the reconciler sees', () => {
    const projected = applyBrokerTables(config, manifest);
    expect(sameTables(brokerTablesOf(config), brokerTablesOf(projected))).toBe(false);
    expect(
      sameTables(
        brokerTablesOf(projected),
        brokerTablesOf(applyBrokerTables(projected, manifest)),
      ),
    ).toBe(true);
  });
});

test('a serving node may not grant its services to an outer caller', () => {
  const registry = new ServiceGrantRegistry(
    { serviceGrants: [], serviceNamespaces: { hub: ['owner.'] } },
    (node) => node === 'edge',
  );
  const grant = (caller: string) => ({
    caller,
    target: 'hub',
    service: 'owner.window',
    scope: { kind: 'service-read' as const },
  });
  const ack = registry.declare('hub', {
    target: 'hub',
    grants: [grant('edge'), grant('peer')],
  });
  expect(ack.accepted).toBe(1);
  expect(ack.refused).toEqual([
    {
      service: 'owner.window',
      caller: 'edge',
      detail: 'edge is an outer node: it is granted no calls',
    },
  ]);
  expect(registry.grants()).toEqual([grant('peer')]);
});

test('an outer node that reads its own service is no refusal, and the broker keeps no such grant', () => {
  const registry = new ServiceGrantRegistry(
    { serviceGrants: [], serviceNamespaces: { edge: ['owner.'] } },
    (node) => node === 'edge' || node === 'other-edge',
  );
  const grant = (caller: string) => ({
    ...{ caller, target: 'edge', service: 'owner.window' },
    scope: { kind: 'service-read' as const },
  });
  const ack = registry.declare('edge', {
    target: 'edge',
    grants: [grant('edge'), grant('other-edge'), grant('hub')],
  });
  expect(ack.accepted).toBe(1);
  expect(ack.refused.map(({ caller }) => caller)).toEqual(['other-edge']);
  expect(registry.grants()).toEqual([grant('hub')]);
});

describe('where a connection came from', () => {
  test('a remote socket is its own address and its headers are ignored', () => {
    expect(peerAddress('198.51.100.4', '203.0.113.7', true)).toBe('198.51.100.4');
    expect(peerAddress('::ffff:198.51.100.4', undefined, false)).toBe('198.51.100.4');
  });

  test('a local peer is the proxy: the right-most forwarded entry, or unknown without one', () => {
    expect(peerAddress('127.0.0.1', '10.0.0.1, 203.0.113.7', false)).toBe('203.0.113.7');
    expect(peerAddress('127.0.0.1', undefined, false)).toBeNull();
    expect(peerAddress(undefined, ['10.0.0.1', '203.0.113.7'], true)).toBe('203.0.113.7');
  });

  test('a socket the runtime does not report is unknown unless the broker listens on loopback', () => {
    expect(peerAddress(undefined, '203.0.113.7', false)).toBeNull();
    expect(isLoopbackHost('127.0.0.1')).toBe(true);
    expect(isLoopbackHost('::1')).toBe(true);
    expect(isLoopbackHost('0.0.0.0')).toBe(false);
  });
});

/** One presence row as the SDK reader of `/health` takes it. */
const PresenceReaderRow = BrokerHealthSchema.shape.nodes.element;

test('the SDK reads a zone this release does not know as unrecognized, and a broker that writes none as null', () => {
  const row = {
    nodeId: 'edge',
    online: true,
    serves: true,
    connections: 1,
    since: '2026-12-03T00:00:00.000Z',
    version: '1.0.0',
    behind: null,
    versionSeenAt: '2026-12-03T00:00:00.000Z',
    departure: null,
    observingSince: '2026-12-03T00:00:00.000Z',
  };
  const zoneOf = (value: unknown) =>
    PresenceReaderRow.parse(value === undefined ? row : { ...row, zone: value }).zone;
  expect(zoneOf('outer')).toBe('outer');
  expect(zoneOf('partner')).toBe('unrecognized');
  expect(zoneOf(null)).toBeNull();
  expect(zoneOf(undefined)).toBeNull();
});

describe('one-release cutover for already-signed pre-zone bundles', () => {
  test('openBundle and inspectConfig stay aligned on a kept pre-zone bundle without fabricating zones, while new manifests still require zone', () => {
    const key = generateSigningKey();
    const trust = [{ id: 'release-cutover', publicKey: publicKeyOf(key.privateKeyPem) }];
    const preZone = FleetKeptManifestSchema.parse({
      version: 1,
      members: { hub: { copy: 'full' }, edge: { copy: 'own' } },
      access: [{ from: 'hub', to: 'edge', commands: ['follow'] }],
    });
    expect(FleetManifestSchema.safeParse(preZone).success).toBe(false);
    const issuedAt = '2026-11-29T01:10:50.566Z';
    const preZoneBundle = {
      format: FLEET_BUNDLE_FORMAT,
      serial: 100,
      full: signDocument(
        { kind: 'full', serial: 100, issuedAt, manifest: preZone },
        'release-cutover',
        key.privateKeyPem,
      ),
      slices: {
        edge: signDocument(
          {
            kind: 'slice',
            serial: 100,
            issuedAt,
            node: 'edge',
            tables: nodeTables(preZone, 'edge'),
          },
          'release-cutover',
          key.privateKeyPem,
        ),
      },
    };
    const opened = openBundle(preZoneBundle, trust, { requireFull: true });
    expect(opened.ok).toBe(true);
    if (!opened.ok || opened.opened.manifest === null)
      throw new Error('expected pre-zone bundle to open');

    const root = mkdtempSync(join(tmpdir(), 'wire-prezone-cutover-'));
    try {
      const copyPath = join(root, 'fleet-bundle.json');
      const brokerPath = join(root, 'broker.json');
      writeFileSync(copyPath, JSON.stringify(preZoneBundle));
      const baseBroker = {
        nodes: [
          { id: 'hub', tokenSha256s: ['a'.repeat(64)] },
          { id: 'edge', tokenSha256s: ['b'.repeat(64)] },
        ],
        fleet: { copy: copyPath, trust },
      };
      const projected = applyBrokerTables(baseBroker, opened.opened.manifest);
      const parsedProjected = BrokerConfigSchema.parse(projected);
      // Pre-zone bundle must NOT fabricate zone: 'inner' onto broker rows.
      expect(parsedProjected.nodes.every((node) => node.zone === undefined)).toBe(true);
      writeFileSync(brokerPath, JSON.stringify(projected));
      const inspection = inspectConfig('broker', brokerPath);
      expect(inspection.fleet?.state).toBe('aligned');
      expect(inspection.fleet?.serial).toBe(100);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }

    // Negative control: outer invariants still hold inside kept bundles.
    const invalidOuter = {
      format: FLEET_BUNDLE_FORMAT,
      serial: 101,
      full: signDocument(
        {
          kind: 'full',
          serial: 101,
          issuedAt,
          manifest: {
            version: 1,
            members: { edge: { copy: 'full', zone: 'outer' } },
            access: [],
          },
        },
        'release-cutover',
        key.privateKeyPem,
      ),
      slices: {},
    };
    expect(openBundle(invalidOuter, trust, { requireFull: true }).ok).toBe(false);
  });
});
