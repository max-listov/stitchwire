import { describe, expect, it } from 'bun:test';
import { mkdtempSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { FleetManifestSchema } from '../packages/contracts/src/fleet/manifest.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import {
  loadOrCreateDirectIdentity,
  matchPeerByCertSha256,
} from '../packages/runtime/src/direct/identity.ts';
import {
  isAllowedDirectIp,
  isInLocalSubnet,
  type LocalInterface,
  resolveDirectBindHosts,
} from '../packages/runtime/src/direct/network.ts';
import { buildBundle } from '../packages/runtime/src/fleet/bundle.ts';
import {
  applyNodeTables,
  nodeTables,
  nodeTablesOf,
} from '../packages/runtime/src/fleet/projection.ts';
import { generateSigningKey } from '../packages/runtime/src/fleet/signature.ts';
import { canUpdateNodeInPlace } from '../packages/runtime/src/node/config-update.ts';

const SHA_A = 'a'.repeat(64);
const SHA_B = 'b'.repeat(64);

function sampleNodeConfig(overrides: Record<string, unknown> = {}) {
  return NodeConfigSchema.parse({
    nodeId: 'alpha',
    brokers: [{ id: 'primary', url: 'http://127.0.0.1:4100', token: 'a'.repeat(24) }],
    ...overrides,
  });
}

describe('direct LAN policy, fleet projection and network guards', () => {
  it('keeps signed fleet bundles byte-for-byte unchanged when no directCertSha256 or ssh grants exist', () => {
    const manifest = FleetManifestSchema.parse({
      version: 1,
      members: {
        alpha: { copy: 'full', zone: 'inner' },
        beta: { copy: 'own', zone: 'inner' },
      },
      access: [{ from: 'alpha', to: 'beta', services: { demo: ['service-read'] } }],
    });
    const key = generateSigningKey();
    const bundle = buildBundle({
      manifest,
      serial: 1,
      issuedAt: '2026-12-30T10:00:00.000Z',
      keyId: 'k1',
      privateKeyPem: key.privateKeyPem,
    });
    const tablesAlpha = nodeTables(manifest, 'alpha');
    const tablesBeta = nodeTables(manifest, 'beta');
    expect(tablesAlpha.direct).toBeUndefined();
    expect(tablesBeta.direct).toBeUndefined();
    expect(JSON.stringify(bundle)).not.toContain('direct');
  });

  it('forbids directCertSha256 on outer members and excludes outer nodes from direct projections', () => {
    const invalid = FleetManifestSchema.safeParse({
      version: 1,
      members: {
        alpha: { copy: 'full', zone: 'inner', directCertSha256: SHA_A },
        edge: { copy: 'own', zone: 'outer', directCertSha256: SHA_B },
      },
      access: [{ from: 'alpha', to: 'edge', services: { demo: ['service-read'] } }],
    });
    expect(invalid.success).toBe(false);

    const valid = FleetManifestSchema.parse({
      version: 1,
      members: {
        alpha: { copy: 'full', zone: 'inner', directCertSha256: SHA_A },
        beta: { copy: 'full', zone: 'inner', directCertSha256: SHA_B },
        edge: { copy: 'own', zone: 'outer' },
      },
      access: [
        { from: 'alpha', to: 'beta', services: { demo: ['service-read'] }, ssh: true },
        { from: 'alpha', to: 'edge', services: { demo: ['service-read'] } },
      ],
    });

    expect(nodeTables(valid, 'edge').direct).toBeUndefined();
    expect(nodeTables(valid, 'alpha').direct).toEqual({
      peers: { beta: { certSha256: SHA_B } },
      sshCallers: [],
    });
    expect(nodeTables(valid, 'beta').direct).toEqual({
      peers: { alpha: { certSha256: SHA_A } },
      sshCallers: ['alpha'],
    });

    // Preserves local `direct.enabled`/`port` while updating projected `peers`/`sshCallers`.
    const baseConfig = {
      nodeId: 'beta',
      direct: { enabled: true, port: 49123, bind: 'lan', allowLoopback: false },
      events: { publish: [], subscribe: [], namespaces: { publish: [], subscribe: [] } },
      services: { bindings: [], grants: [], namespaces: [] },
    };
    const projected = applyNodeTables(baseConfig, nodeTables(valid, 'beta'));
    expect(projected.direct).toEqual({
      enabled: true,
      port: 49123,
      bind: 'lan',
      allowLoopback: false,
      peers: { alpha: { certSha256: SHA_A } },
      sshCallers: ['alpha'],
    });
    expect(nodeTablesOf(projected)).toEqual({
      events: { publish: [], subscribe: [], namespaces: { publish: [], subscribe: [] } },
      services: {
        grants: [
          {
            caller: 'alpha',
            target: 'beta',
            service: 'demo',
            scope: { kind: 'service-read' },
          },
        ],
        namespaces: [],
      },
      direct: {
        peers: { alpha: { certSha256: SHA_A } },
        sshCallers: ['alpha'],
      },
    });
  });

  it('updates direct.peers and direct.sshCallers in place but forces restart on listener changes', () => {
    const base = sampleNodeConfig({
      direct: {
        enabled: true,
        port: 0,
        allowLoopback: true,
        peers: { beta: { certSha256: SHA_B } },
        sshCallers: ['beta'],
      },
    });
    const liveChanged = sampleNodeConfig({
      direct: {
        enabled: true,
        port: 0,
        allowLoopback: true,
        peers: { beta: { certSha256: SHA_A } },
        sshCallers: [],
      },
    });
    const staticChanged = sampleNodeConfig({
      direct: {
        enabled: false,
        port: 0,
        allowLoopback: true,
        peers: { beta: { certSha256: SHA_B } },
        sshCallers: ['beta'],
      },
    });
    expect(canUpdateNodeInPlace(base, liveChanged, 0, false)).toBe(true);
    expect(canUpdateNodeInPlace(base, staticChanged, 0, false)).toBe(false);
  });

  it('matches hinted endpoints strictly against local interface subnets and rejects public IPs', () => {
    const ifaces: LocalInterface[] = [
      {
        address: '192.168.50.2',
        family: 'IPv4',
        netmask: '255.255.255.0',
        internal: false,
      },
      {
        address: 'fd12:3456:789a::2',
        family: 'IPv6',
        netmask: 'ffff:ffff:ffff:ffff::',
        internal: false,
      },
    ];
    expect(isAllowedDirectIp('192.168.50.10', false)).toBe(true);
    expect(isAllowedDirectIp('10.20.30.40', false)).toBe(true);
    expect(isAllowedDirectIp('172.16.0.5', false)).toBe(true);
    expect(isAllowedDirectIp('fd12:3456:789a::99', false)).toBe(true);
    expect(isAllowedDirectIp('1.1.1.1', false)).toBe(false);
    expect(isAllowedDirectIp('198.51.100.5', false)).toBe(false);
    expect(isAllowedDirectIp('127.0.0.1', false)).toBe(false);
    expect(isAllowedDirectIp('127.0.0.1', true)).toBe(true);

    // Same LAN subnet accepted; different RFC 1918 subnet rejected (prevents dialing foreign home router LANs).
    expect(isInLocalSubnet('192.168.50.99', ifaces, false)).toBe(true);
    expect(isInLocalSubnet('192.168.1.5', ifaces, false)).toBe(false);
    expect(isInLocalSubnet('10.0.0.5', ifaces, false)).toBe(false);
    expect(isInLocalSubnet('fd12:3456:789a::42', ifaces, false)).toBe(true);
    expect(isInLocalSubnet('fd99:1111:2222::42', ifaces, false)).toBe(false);

    expect(resolveDirectBindHosts('lan', false, ifaces)).toEqual([
      '192.168.50.2',
      'fd12:3456:789a::2',
    ]);
    expect(() => resolveDirectBindHosts(['198.51.100.10'], false, ifaces)).toThrow(
      /non-private/,
    );
  });

  it('creates permanent direct identity with 0600 mode from birth and matches pins in constant time', () => {
    const dir = mkdtempSync(join(tmpdir(), 'sw-direct-id-'));
    try {
      const certPath = join(dir, 'direct-cert.pem');
      const keyPath = join(dir, 'direct-key.pem');
      const first = loadOrCreateDirectIdentity(certPath, keyPath);
      const second = loadOrCreateDirectIdentity(certPath, keyPath);
      expect(first.certSha256).toMatch(/^[0-9a-f]{64}$/);
      expect(second.certSha256).toBe(first.certSha256);
      expect(statSync(keyPath).mode & 0o777).toBe(0o600);
      expect(statSync(certPath).mode & 0o777).toBe(0o600);

      const pins = new Map([
        ['alpha', first.certSha256],
        ['beta', SHA_B],
      ]);
      expect(matchPeerByCertSha256(pins, first.certSha256)).toBe('alpha');
      expect(matchPeerByCertSha256(pins, SHA_A)).toBeNull();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
