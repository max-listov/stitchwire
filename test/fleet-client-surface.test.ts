import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as surface from '../packages/client/src/fleet.ts';
import {
  FLEET_STORE_FILES,
  FleetInventorySchema,
  FleetTrustFileSchema,
  fleetManifestMatchesBundle,
  hasEnrollingReplicas,
  sameAddresses,
} from '../packages/client/src/fleet.ts';
import { runFleet } from '../packages/runtime/src/cli/fleet.ts';
import { buildBundle } from '../packages/runtime/src/fleet/bundle.ts';
import { generateSigningKey } from '../packages/runtime/src/fleet/signature.ts';

test('the fleet entry of the SDK exports exactly its documented names', () => {
  expect(Object.keys(surface).sort()).toEqual([
    'AdmissionMarkerSchema',
    'FLEET_INVENTORY_FILE',
    'FLEET_MANIFEST_FILE',
    'FLEET_STORE_FILES',
    'FLEET_TRUST_FILE',
    'FleetBundleSchema',
    'FleetInventorySchema',
    'FleetManifestSchema',
    'FleetReplicaSchema',
    'FleetReplicaServiceSchema',
    'FleetRoleAccessSchema',
    'FleetRoleNameSchema',
    'FleetRoleRefSchema',
    'FleetRoleSchema',
    'FleetSourceManifestSchema',
    'FleetSubscriberSchema',
    'FleetTopicRuleSchema',
    'FleetTopicRuleTemplateSchema',
    'FleetTrustFileSchema',
    'FleetTrustSchema',
    'IpAddressSchema',
    'IpAddressesSchema',
    'NodeZoneSchema',
    'expandFleetSourceManifest',
    'fleetManifestMatchesBundle',
    'hasEnrollingReplicas',
    'sameAddresses',
  ]);
  expect(FLEET_STORE_FILES).toEqual([
    'fleet-access.json',
    'fleet-replicas.json',
    'fleet-trust.json',
  ]);
});

test('FleetInventorySchema validates node addresses and rejects broker addresses, bad IPs and duplicate identities', () => {
  const baseBroker = {
    id: 'primary',
    kind: 'broker' as const,
    host: 'broker-1',
    path: '/etc/wire/broker.json',
    root: '/root',
    service: { manager: 'systemd' as const, unit: 'stitchwire-broker' },
    health: 'http://127.0.0.1:8790/health',
    url: 'https://broker.example:8443',
  };
  const outerNode = {
    id: 'edge',
    kind: 'node' as const,
    host: 'edge-host',
    path: '/root/.config/stitchwire/node.json',
    root: '/root',
    service: { manager: 'systemd' as const, unit: 'stitchwire-agent' },
    addresses: ['203.0.113.7'],
  };
  const parsed = FleetInventorySchema.parse({
    version: 1,
    replicas: [outerNode, baseBroker],
  });
  expect(hasEnrollingReplicas(parsed)).toBe(false);

  const enrolling = FleetInventorySchema.parse({
    version: 1,
    replicas: [
      {
        ...outerNode,
        admission: {
          requestId: '6f3c1d5e-0f8b-4c56-9d2a-2b1f5e7c9a10',
          fingerprint: 'a'.repeat(64),
          since: '2026-12-04T00:00:00.000Z',
        },
      },
      baseBroker,
    ],
  });
  expect(hasEnrollingReplicas(enrolling)).toBe(true);

  for (const invalid of [
    { version: 1, replicas: [{ ...baseBroker, addresses: ['203.0.113.7'] }] },
    { version: 1, replicas: [{ ...outerNode, addresses: ['not-an-ip'] }] },
    {
      version: 1,
      replicas: [{ ...outerNode, addresses: ['203.0.113.7', '203.0.113.7'] }],
    },
    { version: 1, replicas: [outerNode, outerNode] },
  ]) {
    expect(FleetInventorySchema.safeParse(invalid).success).toBe(false);
  }
});

test('FleetTrustFileSchema, sameAddresses and fleetManifestMatchesBundle enforce exact store consistency', () => {
  const { privateKeyPem, publicKey } = generateSigningKey();
  expect(
    FleetTrustFileSchema.safeParse({ version: 1, keys: [{ id: 'k1', publicKey }] })
      .success,
  ).toBe(true);
  expect(FleetTrustFileSchema.safeParse({ version: 1, keys: [] }).success).toBe(false);
  expect(
    FleetTrustFileSchema.safeParse({
      version: 1,
      keys: [{ id: 'k1', publicKey }],
      extra: true,
    }).success,
  ).toBe(false);

  expect(
    sameAddresses(['::ffff:203.0.113.7', '2001:db8::1'], ['2001:db8::1', '203.0.113.7']),
  ).toBe(true);
  expect(sameAddresses(['203.0.113.7'], ['203.0.113.8'])).toBe(false);

  const authored = {
    version: 1 as const,
    members: {
      hub: { copy: 'full' as const, zone: 'inner' as const },
      edge: { copy: 'own' as const, zone: 'outer' as const },
    },
    access: [{ from: 'hub', to: 'edge', peer: true as const }],
  };
  const bundle = buildBundle({
    manifest: {
      ...authored,
      topics: {},
      topicNamespaces: {},
      serviceNamespaces: {},
    },
    serial: 1,
    issuedAt: '2026-12-04T00:00:00.000Z',
    keyId: 'k1',
    privateKeyPem,
  });

  // Matches even when authored JSON omits empty default tables.
  expect(fleetManifestMatchesBundle(authored, bundle)).toBe(true);
  // Matches when authored JSON uses topicRules that expand to the signed bundle's topics.
  const authoredWithRule = {
    ...authored,
    topicRules: {
      'release.{node}.lifecycle': {
        delivery: 'ordered' as const,
        subscribers: ['hub'],
      },
    },
  };
  const ruleBundle = buildBundle({
    manifest: surface.expandFleetSourceManifest(authoredWithRule),
    serial: 2,
    issuedAt: '2026-12-04T00:00:00.000Z',
    keyId: 'k1',
    privateKeyPem,
  });
  expect(fleetManifestMatchesBundle(authoredWithRule, ruleBundle)).toBe(true);
  expect(fleetManifestMatchesBundle(authored, ruleBundle)).toBe(false);
  // Negative controls: unpublished edit, reduced own-slice bundle, or malformed manifest.
  expect(fleetManifestMatchesBundle({ ...authored, access: [] }, bundle)).toBe(false);
  expect(fleetManifestMatchesBundle(authored, { ...bundle, full: null })).toBe(false);
  expect(fleetManifestMatchesBundle({ version: 2 }, bundle)).toBe(false);
});

test('stitchwire fleet keygen creates a new signing key directory with private 0700 permissions', async () => {
  const root = mkdtempSync(join(tmpdir(), 'wire-keygen-mode-'));
  const nested = join(root, 'private-config');
  const keyPath = join(nested, 'fleet-signing.key');
  const prevUmask = process.umask(0o022);
  try {
    expect(await runFleet(['keygen', '--id', 'test-key', '--key', keyPath])).toBe(0);
    expect(statSync(nested).mode & 0o777).toBe(0o700);
    expect(statSync(keyPath).mode & 0o777).toBe(0o600);
  } finally {
    process.umask(prevUmask);
    rmSync(root, { recursive: true, force: true });
  }
});
