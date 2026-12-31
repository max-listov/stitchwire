import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createWireClient } from '../packages/client/src/index.ts';
import {
  FleetBundleSchema,
  FleetFullPayloadSchema,
} from '../packages/contracts/src/fleet/bundle.ts';
import { FleetManifestSchema } from '../packages/contracts/src/fleet/manifest.ts';
import {
  expandFleetSourceManifest,
  FleetSourceManifestSchema,
} from '../packages/contracts/src/fleet/source-manifest.ts';
import { fleetManifestMatchesBundle } from '../packages/contracts/src/fleet/store.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { runFleet } from '../packages/runtime/src/cli/fleet.ts';
import { runFleetNamespace } from '../packages/runtime/src/cli/fleet-namespace.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import {
  buildBundle,
  openBundle,
  reduceBundle,
} from '../packages/runtime/src/fleet/bundle.ts';
import { brokerTables, nodeTables } from '../packages/runtime/src/fleet/projection.ts';
import { generateSigningKey } from '../packages/runtime/src/fleet/signature.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { freePort, until } from './support.ts';

const tempDirs: string[] = [];
const cleanups: Array<() => unknown> = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn !== undefined) {
      // tolerates: processes/brokers already stopped during test assertions
      await Promise.resolve(fn()).catch(() => undefined);
    }
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

function baseRoleManifest(roleMembers: string[]) {
  return {
    version: 1 as const,
    members: {
      workstation: { copy: 'full' as const, zone: 'inner' as const },
      hub: { copy: 'full' as const, zone: 'inner' as const },
      spare: { copy: 'own' as const, zone: 'inner' as const },
      edge: { copy: 'own' as const, zone: 'outer' as const },
    },
    roles: {
      observer: {
        members: roleMembers,
        forbidTargets: ['workstation'],
        access: [
          { to: '*', peer: true as const },
          { to: 'hub', commands: ['status-read'], stream: true as const },
          { to: 'edge', commands: ['status-read'], stream: true as const },
        ],
      },
    },
    // Explicit access to `workstation` stays per-node and is never granted by the role.
    access: [
      { from: 'hub', to: 'workstation', commands: ['status-read'] },
      {
        from: 'workstation',
        to: 'workstation',
        commands: ['status-read'],
        stream: true as const,
      },
    ],
    topics: {
      'ops.audit': {
        producer: 'hub',
        subscribers: ['@observer'],
        delivery: 'ordered' as const,
      },
    },
    topicRules: {
      'release.{node}.lifecycle': {
        subscribers: ['@observer'],
        delivery: 'ordered' as const,
      },
    },
    topicNamespaces: {
      'telemetry.workstation.': {
        producer: 'workstation',
        subscribers: ['@observer'],
        maxTopics: 8,
      },
      'telemetry.edge.': {
        producer: 'edge',
        subscribers: ['@observer'],
        maxTopics: 8,
      },
    },
    serviceNamespaces: {
      hub: ['demo.'],
    },
  };
}

describe('fleet source manifest roles and @role subscribers', () => {
  test('adding and removing a node in one role line grants/removes all reads, streams, and subscriptions without touching protected targets', () => {
    const withoutSpare = baseRoleManifest(['workstation', 'hub']);
    // Signed-edition schema rejects `roles` and `@role` directly; source schema accepts them.
    expect(FleetManifestSchema.safeParse(withoutSpare).success).toBe(false);
    expect(FleetSourceManifestSchema.safeParse(withoutSpare).success).toBe(true);

    const expandedWithout = expandFleetSourceManifest(withoutSpare);
    expect('roles' in expandedWithout).toBe(false);
    expect('topicRules' in expandedWithout).toBe(false);
    expect(expandedWithout.access.filter((e) => e.from === 'spare')).toEqual([]);
    expect(expandedWithout.topics['ops.audit']?.subscribers).toEqual([
      'hub',
      'workstation',
    ]);
    expect(expandedWithout.topics['release.edge.lifecycle']?.subscribers).toEqual([
      'hub',
      'workstation',
    ]);
    expect(expandedWithout.topicNamespaces['telemetry.edge.']?.subscribers).toEqual([
      'hub',
      'workstation',
    ]);

    // Add `spare` to `roles.observer.members` in ONE line.
    const withSpare = baseRoleManifest(['workstation', 'hub', 'spare']);
    const expandedWith = expandFleetSourceManifest(withSpare);
    expect(FleetManifestSchema.safeParse(expandedWith).success).toBe(true);

    // `spare` has identical read/stream/peer access as `hub` everywhere EXCEPT `workstation`!
    const spareAccess = expandedWith.access.filter((e) => e.from === 'spare');
    const hubNonWorkstationAccess = expandedWith.access
      .filter((e) => e.from === 'hub' && e.to !== 'workstation')
      .map(({ from: _from, ...rest }) => rest);
    expect(spareAccess.map(({ from: _from, ...rest }) => rest)).toEqual(
      hubNonWorkstationAccess,
    );
    expect(spareAccess.some((e) => e.to === 'workstation')).toBe(false);

    // `spare` is subscribed everywhere `@observer` is referenced.
    expect(expandedWith.topics['ops.audit']?.subscribers).toEqual([
      'hub',
      'spare',
      'workstation',
    ]);
    expect(expandedWith.topics['release.edge.lifecycle']?.subscribers).toEqual([
      'hub',
      'spare',
      'workstation',
    ]);
    expect(expandedWith.topicNamespaces['telemetry.workstation.']?.subscribers).toEqual([
      'hub',
      'spare',
      'workstation',
    ]);
    expect(expandedWith.topicNamespaces['telemetry.edge.']?.subscribers).toEqual([
      'hub',
      'spare',
      'workstation',
    ]);

    // Removing `spare` from the role removes every grant cleanly across all sections.
    const removed = expandFleetSourceManifest(baseRoleManifest(['workstation', 'hub']));
    expect(removed).toEqual(expandedWithout);
    expect(removed.access.some((e) => e.from === 'spare')).toBe(false);
    expect(
      Object.values(removed.topics).some((t) => t.subscribers.includes('spare')),
    ).toBe(false);
    expect(
      Object.values(removed.topicNamespaces).some((ns) =>
        ns.subscribers.includes('spare'),
      ),
    ).toBe(false);
  });

  test('merges role grants with explicit per-pair access cleanly and deduplicates overlapping subscribers', () => {
    const manifest = {
      ...baseRoleManifest(['workstation', 'hub']),
      access: [
        { from: 'hub', to: 'workstation', commands: ['status-read'] },
        // Explicit extra command + ssh on `hub -> edge` merges with role's `status-read` + `stream`.
        { from: 'hub', to: 'edge', commands: ['extra-op'], ssh: true as const },
      ],
      topicNamespaces: {
        'telemetry.edge.': {
          producer: 'edge',
          // `hub` named both via `@observer` and explicitly -> deduplicated cleanly.
          subscribers: ['@observer', 'hub'],
          maxTopics: 8,
        },
      },
    };
    const expanded = expandFleetSourceManifest(manifest);
    const hubToEdge = expanded.access.find((e) => e.from === 'hub' && e.to === 'edge');
    expect(hubToEdge).toEqual({
      from: 'hub',
      to: 'edge',
      commands: ['extra-op', 'status-read'],
      stream: true,
      ssh: true,
    });
    expect(expanded.topicNamespaces['telemetry.edge.']?.subscribers).toEqual([
      'hub',
      'workstation',
    ]);
  });

  test('refuses invalid role definitions: outer member, forbidTargets violation, ssh in role, wildcard command/stream, unknown role refs', () => {
    const base = baseRoleManifest(['workstation', 'hub']);
    const cases: Array<{ name: string; manifest: unknown; match: string }> = [
      {
        name: 'outer node in role members',
        manifest: {
          ...base,
          roles: {
            observer: { ...base.roles.observer, members: ['hub', 'edge'] },
          },
        },
        match: 'outer node',
      },
      {
        name: 'unknown node in role members',
        manifest: {
          ...base,
          roles: {
            observer: { ...base.roles.observer, members: ['hub', 'ghost'] },
          },
        },
        match: 'not a member',
      },
      {
        name: 'role targeting a forbidTargets node',
        manifest: {
          ...base,
          roles: {
            observer: {
              ...base.roles.observer,
              access: [
                ...base.roles.observer.access,
                { to: 'workstation', commands: ['status-read'] },
              ],
            },
          },
        },
        match: "forbids targeting 'workstation'",
      },
      {
        name: 'ssh inside role access',
        manifest: {
          ...base,
          roles: {
            observer: {
              ...base.roles.observer,
              access: [{ to: 'hub', ssh: true }],
            },
          },
        },
        match: 'Unrecognized key',
      },
      {
        name: 'wildcard commands in role access',
        manifest: {
          ...base,
          roles: {
            observer: {
              ...base.roles.observer,
              access: [{ to: '*', commands: ['status-read'] }],
            },
          },
        },
        match: 'concrete target node',
      },
      {
        name: 'wildcard stream in role access',
        manifest: {
          ...base,
          roles: {
            observer: {
              ...base.roles.observer,
              access: [{ to: '*', stream: true }],
            },
          },
        },
        match: 'concrete target node',
      },
      {
        name: 'unknown @role in topicNamespaces',
        manifest: {
          ...base,
          topicNamespaces: {
            'telemetry.edge.': {
              producer: 'edge',
              subscribers: ['@missing'],
              maxTopics: 8,
            },
          },
        },
        match: "unknown role '@missing'",
      },
      {
        name: 'unknown @role in topics',
        manifest: {
          ...base,
          topics: {
            'ops.audit': {
              producer: 'hub',
              subscribers: ['@missing'],
              delivery: 'ordered',
            },
          },
        },
        match: "unknown role '@missing'",
      },
      {
        name: 'unknown @role in topicRules',
        manifest: {
          ...base,
          topicRules: {
            'release.{node}.lifecycle': {
              subscribers: ['@missing'],
              delivery: 'ordered',
            },
          },
        },
        match: "unknown role '@missing'",
      },
      {
        name: 'prototype property name @constructor in subscribers returns validation error rather than TypeError',
        manifest: {
          ...base,
          topics: {
            'ops.audit': {
              producer: 'hub',
              subscribers: ['@constructor'],
              delivery: 'ordered',
            },
          },
        },
        match: "unknown role '@constructor'",
      },
      {
        name: 'prototype property name @tostring in topicNamespaces returns validation error',
        manifest: {
          ...base,
          topicNamespaces: {
            'telemetry.edge.': {
              producer: 'edge',
              subscribers: ['@tostring'],
              maxTopics: 8,
            },
          },
        },
        match: "unknown role '@tostring'",
      },
    ];

    for (const item of cases) {
      const res = FleetSourceManifestSchema.safeParse(item.manifest);
      expect(res.success, item.name).toBe(false);
      if (!res.success) {
        const joined = res.error.issues.map((issue) => issue.message).join('; ');
        expect(joined, item.name).toContain(item.match);
      }
    }
  });

  test('signed bundle and reduced copy: own slice contain zero roles/topicRules (0.70.0 compatible) and fleet namespace preserves roles on disk', async () => {
    const dir = makeTempDir('sw-fleet-roles-cli-');
    const keyPath = join(dir, 'fleet.key');
    const manifestPath = join(dir, 'fleet-access.json');
    const bundlePath = join(dir, 'fleet-bundle.json');
    const nodePath = join(dir, 'node.json');
    const key = generateSigningKey();
    writeFileSync(keyPath, key.privateKeyPem, { mode: 0o600 });

    const source = baseRoleManifest(['workstation', 'hub', 'spare']);
    writeFileSync(manifestPath, `${JSON.stringify(source, null, 2)}\n`, { mode: 0o600 });

    // 1. `stitchwire fleet sign` expands roles into a strict 0.70.0-compatible signed bundle.
    await runFleet([
      'sign',
      '--manifest',
      manifestPath,
      '--key',
      keyPath,
      '--id',
      'k1',
      '--serial',
      '100',
      '--out',
      bundlePath,
    ]);

    const rawBundle = JSON.parse(readFileSync(bundlePath, 'utf8'));
    const parsedBundle = FleetBundleSchema.parse(rawBundle);
    expect(parsedBundle.full).not.toBeNull();
    const payload = FleetFullPayloadSchema.parse(
      JSON.parse(parsedBundle.full?.payload ?? '{}'),
    );
    expect('roles' in payload.manifest).toBe(false);
    expect('topicRules' in payload.manifest).toBe(false);
    expect(FleetManifestSchema.safeParse(payload.manifest).success).toBe(true);
    expect(fleetManifestMatchesBundle(source, rawBundle)).toBe(true);

    // 2. Reduced bundle for `copy: own` node (`edge`, analogous to `edge-ru` on 0.70.0) opens cleanly.
    const trust = [{ id: 'k1', publicKey: key.publicKey }];
    const openedFull = openBundle(parsedBundle, trust, { requireFull: true });
    expect(openedFull.ok).toBe(true);
    if (!openedFull.ok) throw new Error(openedFull.detail);
    const reducedForEdge = reduceBundle(openedFull.opened, 'edge');
    const openedEdge = openBundle(reducedForEdge, trust, { requireFull: false });
    expect(openedEdge.ok).toBe(true);
    if (openedEdge.ok) {
      expect(openedEdge.opened.manifest).toBeNull();
      expect(openedEdge.opened.slices.get('edge')?.events.namespaces.publish).toEqual([
        'telemetry.edge.',
      ]);
    }

    // 3. `stitchwire fleet namespace add` preserves `roles` and `@role` on disk while signing expanded bundle.
    writeFileSync(
      nodePath,
      JSON.stringify({
        nodeId: 'workstation',
        serves: true,
        agentSocket: join(dir, 'agent.sock'),
        brokers: [{ id: 'primary', url: 'http://127.0.0.1:1', token: 't'.repeat(40) }],
        fleet: { copy: bundlePath, trust },
      }),
      { mode: 0o600 },
    );
    await runFleetNamespace([
      'add',
      'obs.',
      '--node',
      'spare',
      '--config',
      nodePath,
      '--manifest',
      manifestPath,
      '--key',
      keyPath,
      '--id',
      'k1',
      '--no-wait',
    ]);

    const updatedSource = FleetSourceManifestSchema.parse(
      JSON.parse(readFileSync(manifestPath, 'utf8')),
    );
    expect(updatedSource.roles?.observer?.members).toEqual([
      'workstation',
      'hub',
      'spare',
    ]);
    expect(updatedSource.topicNamespaces['telemetry.edge.']?.subscribers).toEqual([
      '@observer',
    ]);
    expect(updatedSource.serviceNamespaces.spare).toEqual(['obs.']);

    const updatedBundle = JSON.parse(readFileSync(bundlePath, 'utf8'));
    expect(fleetManifestMatchesBundle(updatedSource, updatedBundle)).toBe(true);
  });

  test('live broker enforces expanded role grants: spare reads hub/edge, is denied on workstation, and loses access when removed from role', async () => {
    const dir = makeTempDir('sw-fleet-roles-live-');
    const port = freePort();
    const tokens = {
      workstation: 'w'.repeat(40),
      hub: 'h'.repeat(40),
      spare: 's'.repeat(40),
      edge: 'e'.repeat(40),
    };
    const key = generateSigningKey();
    const trust = [{ id: 'k1', publicKey: key.publicKey }];

    // Build initial bundle WITH `spare` in `roles.observer`.
    const expanded1 = expandFleetSourceManifest(
      baseRoleManifest(['workstation', 'hub', 'spare']),
    );
    const bundle1 = buildBundle({
      manifest: expanded1,
      serial: 10,
      issuedAt: new Date().toISOString(),
      keyId: 'k1',
      privateKeyPem: key.privateKeyPem,
    });
    const opened1 = openBundle(bundle1, trust, { requireFull: true });
    expect(opened1.ok).toBe(true);
    if (!opened1.ok) throw new Error('bundle1 invalid');

    const brokerTables1 = brokerTables(
      expanded1,
      new Set(['workstation', 'hub', 'spare', 'edge']),
    );
    const broker = await startBroker(
      BrokerConfigSchema.parse({
        port,
        auditPath: join(dir, 'audit.jsonl'),
        nodes: [
          {
            id: 'workstation',
            tokenSha256s: [sha256(tokens.workstation)],
            zone: 'inner',
          },
          { id: 'hub', tokenSha256s: [sha256(tokens.hub)], zone: 'inner' },
          { id: 'spare', tokenSha256s: [sha256(tokens.spare)], zone: 'inner' },
          { id: 'edge', tokenSha256s: [sha256(tokens.edge)], zone: 'outer' },
        ],
        ...brokerTables1,
      }),
    );
    cleanups.push(() => broker.stop());

    const startNode = async (id: keyof typeof tokens) => {
      const sock = join(dir, `${id}.sock`);
      const projected = nodeTables(expanded1, id);
      const agent = await startAgent(
        NodeConfigSchema.parse({
          nodeId: id,
          serves: true,
          agentSocket: sock,
          brokers: [
            { id: 'primary', url: `http://127.0.0.1:${port}`, token: tokens[id] },
          ],
          allow: { 'status-read': { bin: '/bin/echo' } },
          events: projected.events,
          services: {
            bindings: [],
            grants: projected.services.grants,
            namespaces: projected.services.namespaces,
          },
        }),
      );
      cleanups.push(() => agent.stop());
      return { sock, agent };
    };

    const workstation = await startNode('workstation');
    const hub = await startNode('hub');
    const spare = await startNode('spare');
    const edge = await startNode('edge');
    const spareClient = createWireClient({ socketPath: spare.sock });
    cleanups.push(() => spareClient.close());
    expect(
      await until(async () => {
        const st = await spareClient.status();
        return (
          st.connected &&
          ['workstation', 'hub', 'edge'].every((id) =>
            st.nodes.some((n) => n.nodeId === id && n.online),
          )
        );
      }, 10_000),
    ).toBe(true);

    // 1. With `spare` in role: can call `status-read` on `hub` and `edge`, DENIED on `workstation`.
    const hubCall = await spareClient.call({ to: 'hub', argv: ['status-read'] });
    expect(hubCall.code).toBe(0);
    const edgeCall = await spareClient.call({ to: 'edge', argv: ['status-read'] });
    expect(edgeCall.code).toBe(0);
    const wsCall = await spareClient.call({ to: 'workstation', argv: ['status-read'] });
    expect(wsCall.failure).toBe('denied');

    // 2. Remove `spare` from role and apply updated broker tables in place -> `hub` and `edge` DENIED.
    const expanded2 = expandFleetSourceManifest(baseRoleManifest(['workstation', 'hub']));
    const brokerTables2 = brokerTables(
      expanded2,
      new Set(['workstation', 'hub', 'spare', 'edge']),
    );
    const applied = await broker.update(
      BrokerConfigSchema.parse({
        port,
        auditPath: join(dir, 'audit.jsonl'),
        nodes: [
          {
            id: 'workstation',
            tokenSha256s: [sha256(tokens.workstation)],
            zone: 'inner',
          },
          { id: 'hub', tokenSha256s: [sha256(tokens.hub)], zone: 'inner' },
          { id: 'spare', tokenSha256s: [sha256(tokens.spare)], zone: 'inner' },
          { id: 'edge', tokenSha256s: [sha256(tokens.edge)], zone: 'outer' },
        ],
        ...brokerTables2,
      }),
    );
    expect(applied).toBe('applied');

    const hubAfter = await spareClient.call({ to: 'hub', argv: ['status-read'] });
    expect(hubAfter.failure).toBe('denied');
    const edgeAfter = await spareClient.call({ to: 'edge', argv: ['status-read'] });
    expect(edgeAfter.failure).toBe('denied');
    // Silence unused vars for clarity.
    expect([workstation.sock, hub.sock, edge.sock]).toHaveLength(3);
  });
});
