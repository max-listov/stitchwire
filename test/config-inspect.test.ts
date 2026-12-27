import { expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { inspectConfig } from '../packages/runtime/src/config/inspect.ts';
import { loadNodeConfig } from '../packages/runtime/src/config/io.ts';
import { fleetSigner } from './signed-fleet.ts';

test('inspection reads the configured retained copy and returns credential digests only', () => {
  const root = mkdtempSync('/tmp/config-inspection-');
  const path = join(root, 'config/node.json');
  const copy = join(root, 'elsewhere/policy.json');
  try {
    mkdirSync(join(root, 'config'));
    mkdirSync(join(root, 'elsewhere'));
    const key = fleetSigner('fixture');
    const token = 'q'.repeat(40);
    const bundle = key.edition(
      { version: 1, members: { worker: { copy: 'full', zone: 'inner' } }, access: [] },
      7,
      '2026-01-01T00:00:00.000Z',
    );
    writeFileSync(copy, JSON.stringify(bundle));
    writeFileSync(
      path,
      JSON.stringify({
        nodeId: 'worker',
        brokers: [{ id: 'primary', url: 'https://example.invalid', token }],
        fleet: { copy, trust: key.trust },
      }),
    );
    const before = readFileSync(path);
    const info = inspectConfig('node', path);
    expect(info.fleet).toMatchObject({
      copy,
      serial: 7,
      state: 'aligned',
      signers: ['fixture'],
    });
    expect(info.brokers[0]?.tokenSha256).toBe(
      new Bun.CryptoHasher('sha256').update(token).digest('hex'),
    );
    expect(JSON.stringify(info)).not.toContain(token);
    expect(readFileSync(path)).toEqual(before);
    writeFileSync(copy, '{}');
    expect(inspectConfig('node', path).fleet).toMatchObject({
      state: 'unknown',
      serial: null,
    });
    expect(readFileSync(path)).toEqual(before);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('omitted fleet.copy resolves beside the config file for inspect and load', () => {
  const root = mkdtempSync('/tmp/config-inspection-adjacent-');
  const path = join(root, 'legacy/node.json');
  const adjacent = join(root, 'legacy/fleet-bundle.json');
  try {
    mkdirSync(join(root, 'legacy'));
    const key = fleetSigner('adjacent');
    const bundle = key.edition(
      { version: 1, members: { worker: { copy: 'full', zone: 'inner' } }, access: [] },
      9,
      '2026-01-01T00:00:00.000Z',
    );
    writeFileSync(adjacent, JSON.stringify(bundle));
    writeFileSync(
      path,
      JSON.stringify({
        nodeId: 'worker',
        brokers: [
          { id: 'primary', url: 'https://example.invalid', token: 'r'.repeat(40) },
        ],
        fleet: { trust: key.trust },
      }),
    );
    expect(loadNodeConfig(path).fleet?.copy).toBe(adjacent);
    expect(inspectConfig('node', path).fleet).toMatchObject({
      copy: adjacent,
      serial: 9,
      state: 'aligned',
      signers: ['adjacent'],
    });
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
