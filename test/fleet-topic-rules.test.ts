import { expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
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
  FleetTopicRuleTemplateSchema,
} from '../packages/contracts/src/fleet/source-manifest.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { runFleet } from '../packages/runtime/src/cli/fleet.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import {
  buildBundle,
  openBundle,
  tablesFor,
} from '../packages/runtime/src/fleet/bundle.ts';
import {
  applyBrokerTables,
  applyNodeTables,
} from '../packages/runtime/src/fleet/projection.ts';
import {
  generateSigningKey,
  publicKeyOf,
} from '../packages/runtime/src/fleet/signature.ts';
import { sortedDeep } from '../packages/runtime/src/json.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { brokerConfig, freePort, waitConnected } from './support.ts';

const RELEASE_PROFILE = {
  delivery: 'ordered' as const,
  maxEventBytes: 65_536,
  maxEventsPerSecond: 64,
  maxSubscribers: 6,
  publicationMode: 'on-change' as const,
  queueDepth: 512,
  subscriberIdleMs: 30_000,
};

test('FleetSourceManifestSchema expands topicRules into strict FleetManifestSchema without topicRules and rejects invalid rules', () => {
  const base = {
    version: 1 as const,
    members: {
      hub: { copy: 'full' as const, zone: 'inner' as const },
      console: { copy: 'full' as const, zone: 'inner' as const },
      gateway: { copy: 'own' as const, zone: 'inner' as const },
      worker1: { copy: 'own' as const, zone: 'outer' as const },
    },
    access: [{ from: 'hub', to: '*', peer: true as const }],
    topicNamespaces: {
      'metrics.worker1.': {
        producer: 'worker1',
        subscribers: ['hub'],
        maxTopics: 8,
      },
    },
    topicRules: {
      'release.{node}.lifecycle': {
        ...RELEASE_PROFILE,
        subscribers: ['hub', 'console'],
        exclude: {
          gateway: 'release runner is not installed on gateway',
        },
      },
    },
  };

  // Signed-edition schema rejects `topicRules` directly: source and edition schemas stay distinct.
  expect(FleetManifestSchema.safeParse(base).success).toBe(false);
  expect(FleetSourceManifestSchema.safeParse(base).success).toBe(true);

  const expanded = expandFleetSourceManifest(base);
  expect('topicRules' in expanded).toBe(false);
  expect(FleetManifestSchema.safeParse(expanded).success).toBe(true);
  expect(Object.keys(expanded.topics)).toEqual([
    'release.console.lifecycle',
    'release.hub.lifecycle',
    'release.worker1.lifecycle',
  ]);
  expect(expanded.topics['release.gateway.lifecycle']).toBeUndefined();
  expect(expanded.topics['release.worker1.lifecycle']).toEqual({
    ...RELEASE_PROFILE,
    producer: 'worker1',
    subscribers: ['hub', 'console'],
  });

  // Adding a new outer node to `members` grants its release topic automatically without a manual row.
  const withNewNode = expandFleetSourceManifest({
    ...base,
    members: {
      ...base.members,
      worker2: { copy: 'own' as const, zone: 'outer' as const },
    },
  });
  expect(withNewNode.topics['release.worker2.lifecycle']).toEqual({
    ...RELEASE_PROFILE,
    producer: 'worker2',
    subscribers: ['hub', 'console'],
  });

  // `zones: ['outer']` matches only outer nodes.
  const outerOnly = expandFleetSourceManifest({
    ...base,
    topicRules: {
      'release.{node}.lifecycle': {
        ...RELEASE_PROFILE,
        subscribers: ['hub'],
        zones: ['outer'],
      },
    },
  });
  expect(Object.keys(outerOnly.topics)).toEqual(['release.worker1.lifecycle']);

  // Negative controls: every unsafe or conflicting rule must fail closed.
  const badCases: Array<[string, unknown, RegExp]> = [
    [
      'outer subscriber',
      {
        ...base,
        topicRules: {
          'release.{node}.lifecycle': {
            ...RELEASE_PROFILE,
            subscribers: ['hub', 'worker1'],
          },
        },
      },
      /outer node/,
    ],
    [
      'outer subscriber even when zones match nothing',
      {
        version: 1,
        members: {
          hub: { copy: 'full', zone: 'inner' },
          worker1: { copy: 'own', zone: 'outer' },
        },
        access: [],
        topicRules: {
          'release.{node}.lifecycle': {
            ...RELEASE_PROFILE,
            subscribers: ['worker1'],
            zones: ['outer'],
            exclude: { worker1: 'temporarily excluded' },
          },
        },
      },
      /outer node/,
    ],
    [
      'collision with explicit topic',
      {
        ...base,
        topics: {
          'release.worker1.lifecycle': {
            ...RELEASE_PROFILE,
            producer: 'worker1',
            subscribers: ['hub'],
          },
        },
      },
      /already declared in topics/,
    ],
    [
      'collision between two rules',
      {
        version: 1,
        members: {
          hub: { copy: 'full', zone: 'inner' },
          alpha: { copy: 'own', zone: 'outer' },
          'release-alpha': { copy: 'own', zone: 'outer' },
        },
        access: [],
        topicRules: {
          'release-{node}.lifecycle': { ...RELEASE_PROFILE, subscribers: ['hub'] },
          '{node}.lifecycle': { ...RELEASE_PROFILE, subscribers: ['hub'] },
        },
      },
      /collides with rule/,
    ],
    [
      'overlap with topicNamespaces',
      {
        ...base,
        topicRules: {
          'metrics.{node}.events': { ...RELEASE_PROFILE, subscribers: ['hub'] },
        },
      },
      /topicNamespace 'metrics\.worker1\.'/,
    ],
    [
      'exclude unknown member',
      {
        ...base,
        topicRules: {
          'release.{node}.lifecycle': {
            ...RELEASE_PROFILE,
            subscribers: ['hub'],
            exclude: { ghost: 'not in fleet' },
          },
        },
      },
      /'ghost' is not a member/,
    ],
    [
      'exclude empty reason',
      {
        ...base,
        topicRules: {
          'release.{node}.lifecycle': {
            ...RELEASE_PROFILE,
            subscribers: ['hub'],
            exclude: { gateway: '   ' },
          },
        },
      },
      /Too small|>=1/i,
    ],
    [
      'template without placeholder',
      {
        ...base,
        topicRules: {
          'release.static.lifecycle': { ...RELEASE_PROFILE, subscribers: ['hub'] },
        },
      },
      /Invalid key|\{node\}/,
    ],
    [
      'explicit producer on rule',
      {
        ...base,
        topicRules: {
          'release.{node}.lifecycle': {
            ...RELEASE_PROFILE,
            producer: 'hub',
            subscribers: ['hub'],
          },
        },
      },
      /derives producer/,
    ],
    [
      'unknown profile key',
      {
        ...base,
        topicRules: {
          'release.{node}.lifecycle': {
            ...RELEASE_PROFILE,
            subscribers: ['hub'],
            bogusLimit: 99,
          },
        },
      },
      /Unrecognized key|bogusLimit/i,
    ],
    [
      'latest-wins with retain',
      {
        ...base,
        topicRules: {
          'release.{node}.lifecycle': {
            delivery: 'latest-wins',
            retain: { maxAgeMs: 5_000, maxBytes: 4_096 },
            subscribers: ['hub'],
          },
        },
      },
      /latest-wins topic cannot retain/,
    ],
  ];

  for (const [label, candidate, pattern] of badCases) {
    const res = FleetSourceManifestSchema.safeParse(candidate);
    expect(res.success, label).toBe(false);
    if (!res.success) {
      const joined = res.error.issues.map((i) => i.message).join(' | ');
      expect(joined, label).toMatch(pattern);
    }
  }
  const missingPlaceholder = FleetTopicRuleTemplateSchema.safeParse(
    'release.static.lifecycle',
  );
  expect(missingPlaceholder.success).toBe(false);
  if (!missingPlaceholder.success) {
    expect(missingPlaceholder.error.issues[0]?.message).toMatch(/\{node\}/);
  }
});

test('transition parity: rule-based source manifest expands identically to explicit per-node topics', () => {
  const members = {
    alpha: { copy: 'full' as const, zone: 'inner' as const },
    beta: { copy: 'full' as const, zone: 'inner' as const },
    gamma: { copy: 'full' as const, zone: 'inner' as const },
    gateway: { copy: 'own' as const, zone: 'inner' as const },
    lab: { copy: 'own' as const, zone: 'inner' as const },
    outer1: { copy: 'own' as const, zone: 'outer' as const },
    outer2: { copy: 'own' as const, zone: 'outer' as const },
    outer3: { copy: 'own' as const, zone: 'outer' as const },
    outer4: { copy: 'own' as const, zone: 'outer' as const },
  };
  const explicit = FleetManifestSchema.parse({
    version: 1,
    members,
    access: [{ from: 'alpha', to: '*', peer: true }],
    topics: Object.fromEntries(
      Object.keys(members)
        .filter((id) => id !== 'gateway')
        .map((id) => [
          `release.${id}.lifecycle`,
          { ...RELEASE_PROFILE, producer: id, subscribers: ['alpha', 'beta'] },
        ]),
    ),
  });
  const ruled = expandFleetSourceManifest({
    version: 1,
    members,
    access: [{ from: 'alpha', to: '*', peer: true }],
    topicRules: {
      'release.{node}.lifecycle': {
        ...RELEASE_PROFILE,
        subscribers: ['alpha', 'beta'],
        exclude: { gateway: 'deployer not installed on gateway' },
      },
    },
  });

  expect(JSON.stringify(sortedDeep(ruled))).toBe(JSON.stringify(sortedDeep(explicit)));
});

test('stitchwire fleet sign expands topicRules into a 0.70.0-compatible signed bundle and delivers live events for a newly added member', async () => {
  const root = mkdtempSync('/tmp/wire-topic-rules-');
  const keyPath = join(root, 'fleet.key');
  const manifestPath = join(root, 'fleet-access.json');
  const bundlePath = join(root, 'fleet-bundle.json');
  const port = freePort();
  const hubToken = 'h'.repeat(40);
  const workerToken = 'w'.repeat(40);
  const outerToken = 'o'.repeat(40);
  const { privateKeyPem } = generateSigningKey();
  const publicKey = publicKeyOf(privateKeyPem);
  writeFileSync(keyPath, privateKeyPem, { mode: 0o600 });

  const sourceManifest = {
    version: 1,
    members: {
      hub: { copy: 'full', zone: 'inner' },
      worker: { copy: 'own', zone: 'outer' },
      bystander: { copy: 'own', zone: 'outer' },
    },
    access: [{ from: 'hub', to: '*', peer: true }],
    topicRules: {
      'release.{node}.lifecycle': {
        ...RELEASE_PROFILE,
        subscribers: ['hub'],
      },
    },
  };
  writeFileSync(manifestPath, JSON.stringify(sourceManifest, null, 2));

  try {
    expect(
      await runFleet([
        'sign',
        '--manifest',
        manifestPath,
        '--id',
        'k1',
        '--key',
        keyPath,
        '--serial',
        '10',
        '--out',
        bundlePath,
      ]),
    ).toBe(0);

    const rawBundle: unknown = JSON.parse(readFileSync(bundlePath, 'utf8'));
    const bundle = FleetBundleSchema.parse(rawBundle);
    expect(bundle.full).not.toBeNull();
    const fullPayload: unknown = JSON.parse(bundle.full?.payload ?? '');
    // Strict 0.70.0-compatible signed edition schema accepts the bundle payload and contains no topicRules.
    const parsedPayload = FleetFullPayloadSchema.parse(fullPayload);
    const strictEdition = FleetManifestSchema.parse(parsedPayload.manifest);
    expect('topicRules' in parsedPayload.manifest).toBe(false);
    expect(Object.keys(strictEdition.topics)).toEqual([
      'release.bystander.lifecycle',
      'release.hub.lifecycle',
      'release.worker.lifecycle',
    ]);

    const opened = openBundle(bundle, [{ id: 'k1', publicKey }], { requireFull: true });
    expect(opened.ok).toBe(true);
    if (!opened.ok || opened.opened.manifest === null) return;

    const brokerCfg = BrokerConfigSchema.parse(
      applyBrokerTables(
        brokerConfig(
          { hub: hubToken, worker: workerToken, bystander: outerToken },
          { port },
        ),
        opened.opened.manifest,
      ),
    );
    const hubTables = tablesFor(opened.opened, 'hub');
    const workerTables = tablesFor(opened.opened, 'worker');
    const bystanderTables = tablesFor(opened.opened, 'bystander');
    expect(hubTables).not.toBeNull();
    expect(workerTables).not.toBeNull();
    expect(bystanderTables).not.toBeNull();
    if (hubTables === null || workerTables === null || bystanderTables === null) return;

    const broker = await startBroker(brokerCfg);
    const hub = await startAgent(
      NodeConfigSchema.parse(
        applyNodeTables(
          {
            brokers: [
              { id: 'primary', url: `http://127.0.0.1:${port}`, token: hubToken },
            ],
            nodeId: 'hub',
            serves: false,
            agentSocket: join(root, 'hub.sock'),
          },
          hubTables,
        ),
      ),
    );
    const worker = await startAgent(
      NodeConfigSchema.parse(
        applyNodeTables(
          {
            brokers: [
              { id: 'primary', url: `http://127.0.0.1:${port}`, token: workerToken },
            ],
            nodeId: 'worker',
            serves: false,
            agentSocket: join(root, 'worker.sock'),
          },
          workerTables,
        ),
      ),
    );
    const bystander = await startAgent(
      NodeConfigSchema.parse(
        applyNodeTables(
          {
            brokers: [
              { id: 'primary', url: `http://127.0.0.1:${port}`, token: outerToken },
            ],
            nodeId: 'bystander',
            serves: false,
            agentSocket: join(root, 'bystander.sock'),
          },
          bystanderTables,
        ),
      ),
    );
    const hubClient = createWireClient({ socketPath: join(root, 'hub.sock') });
    const workerClient = createWireClient({ socketPath: join(root, 'worker.sock') });
    const bystanderClient = createWireClient({
      socketPath: join(root, 'bystander.sock'),
    });
    try {
      await waitConnected(hub, worker, bystander);
      const topic = 'release.worker.lifecycle';

      // Bystander outer node is refused subscription to worker's release topic.
      const deniedSub = bystanderClient.subscribe({ topic });
      const firstDenied = await deniedSub.next();
      expect(firstDenied.done).toBe(false);
      expect(firstDenied.value?.kind).toBe('error');
      await deniedSub.return?.();

      // Hub subscribes and receives the event published by worker.
      const sub = hubClient.subscribe({ topic, lifecycle: true });
      const payload = JSON.stringify({ release: '1.0.0' });
      for await (const item of sub) {
        if (item.kind === 'subscription' && item.frame.subscriptionState === 'ready') {
          const pub = await workerClient.publish({
            topic,
            bootId: crypto.randomUUID(),
            seq: 1,
            data: payload,
          });
          expect(pub.ok).toBe(true);
        } else if (item.kind === 'event') {
          expect(new TextDecoder().decode(item.data)).toBe(payload);
          break;
        }
      }
      await sub.return?.();
    } finally {
      hubClient.close();
      workerClient.close();
      bystanderClient.close();
      await hub.stop();
      await worker.stop();
      await bystander.stop();
      await broker.stop();
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}, 20_000);

test('stitchwire fleet namespace preserves topicRules on disk while signing expanded editions', async () => {
  const root = mkdtempSync('/tmp/wire-ns-topic-rules-');
  const keyPath = join(root, 'fleet.key');
  const manifestPath = join(root, 'fleet-access.json');
  const copyPath = join(root, 'fleet-bundle.json');
  const configPath = join(root, 'node.json');
  const { privateKeyPem } = generateSigningKey();
  const publicKey = publicKeyOf(privateKeyPem);
  writeFileSync(keyPath, privateKeyPem, { mode: 0o600 });

  const sourceManifest = {
    version: 1 as const,
    members: {
      hub: { copy: 'full' as const, zone: 'inner' as const },
      worker: { copy: 'own' as const, zone: 'outer' as const },
    },
    access: [{ from: 'hub', to: '*', peer: true as const }],
    topicRules: {
      'release.{node}.lifecycle': {
        ...RELEASE_PROFILE,
        subscribers: ['hub'],
      },
    },
  };
  writeFileSync(manifestPath, JSON.stringify(sourceManifest, null, 2));
  const initialBundle = buildBundle({
    manifest: expandFleetSourceManifest(sourceManifest),
    serial: 5,
    issuedAt: '2026-12-30T00:00:00.000Z',
    keyId: 'k1',
    privateKeyPem,
  });
  writeFileSync(copyPath, JSON.stringify(initialBundle, null, 2));
  writeFileSync(
    configPath,
    JSON.stringify({
      brokers: [{ id: 'primary', url: 'http://127.0.0.1:1', token: 'a'.repeat(40) }],
      nodeId: 'hub',
      serves: false,
      agentSocket: join(root, 'hub.sock'),
      fleet: {
        copy: copyPath,
        trust: [{ id: 'k1', publicKey }],
      },
    }),
  );

  try {
    expect(
      await runFleet([
        'namespace',
        'add',
        'owner.',
        '--node',
        'worker',
        '--manifest',
        manifestPath,
        '--id',
        'k1',
        '--key',
        keyPath,
        '--config',
        configPath,
        '--no-wait',
      ]),
    ).toBe(0);

    // Source manifest on disk still keeps `topicRules` and does not flatten them into `topics`.
    const updatedSource = FleetSourceManifestSchema.parse(
      JSON.parse(readFileSync(manifestPath, 'utf8')),
    );
    expect(updatedSource.topicRules?.['release.{node}.lifecycle']).toBeDefined();
    expect(updatedSource.topics).toEqual({});
    expect(updatedSource.serviceNamespaces.worker).toEqual(['owner.']);

    // Signed edition on disk carries the expanded topics and NO `topicRules`.
    const signedBundle = FleetBundleSchema.parse(
      JSON.parse(readFileSync(copyPath, 'utf8')),
    );
    expect(signedBundle.serial).toBeGreaterThan(5);
    const signedPayload = FleetFullPayloadSchema.parse(
      JSON.parse(signedBundle.full?.payload ?? ''),
    );
    expect('topicRules' in signedPayload.manifest).toBe(false);
    expect(Object.keys(signedPayload.manifest.topics)).toEqual([
      'release.hub.lifecycle',
      'release.worker.lifecycle',
    ]);
    expect(signedPayload.manifest.serviceNamespaces.worker).toEqual(['owner.']);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
