import { expect, test } from 'bun:test';
import { assertClientSupport, assertRootReadmeClientSupport } from '../scripts/client-support.ts';
import { assertPublishedSdkIdentity, releasesOf } from '../scripts/published-sdk.ts';

const CLIENT_SPEC = {
  engines: { node: '>=22.3.0', bun: '>=1.4.4' },
  peerDependencies: { stitchkit: '>=0.127.0 <1', zod: '^4.6.5' },
};

const VALID_CLIENT_README = [
  'Install with `bun add @stitchwire/client stitchkit zod`.',
  'Direct HTTP-over-Unix access requires no SDK and no StitchKit.',
  '`@stitchwire/client/contracts` requires only `zod` (no StitchKit).',
  'The `@stitchwire/client` transport SDK declares `stitchkit` and `zod` as peer dependencies, while supporting raw `invokeService` without writing StitchKit service contracts.',
  'Node 22.3.0+ and Bun 1.4.4+; ESM only.',
].join('\n');

const VALID_ROOT_README = [
  '<img src="https://img.shields.io/badge/client-Node%20%E2%89%A522.3.0%20%7C%20Bun%20%E2%89%A51.4.4-339933" alt="Node >= 22.3.0 | Bun >= 1.4.4" />',
  '### Typed client SDK (Node ≥22.3.0 or Bun ≥1.4.4)',
  '```bash',
  'bun add @stitchwire/client stitchkit zod',
  'npm install @stitchwire/client stitchkit zod',
  '```',
  'Direct HTTP-over-Unix access requires no SDK and no StitchKit.',
  '`@stitchwire/client/contracts` requires only `zod` (no StitchKit).',
  'The `@stitchwire/client` transport SDK declares `stitchkit` and `zod` as peer dependencies, while supporting raw `invokeService` without writing StitchKit service contracts.',
].join('\n');

test('SDK identity checks every catalog page and refuses unreadable history before create', async () => {
  const name = 'stitchwire-client-1.2.3.tgz',
    listed = new Map([[name, 'a'.repeat(64)]]);
  const releases = Array.from({ length: 141 }, (_, index) => ({
    tag_name: `v0.${index}.0`,
    assets: index === 140 ? [{ name }] : [],
  }));
  const pages = [releases.slice(0, 100), releases.slice(100)];
  let creates = 0;
  const publish = async (
    catalog: unknown,
    download: () => Promise<{ digest: string } | { problem: string }>,
  ) => {
    await assertPublishedSdkIdentity('v1.0.0', listed, releasesOf(catalog), download);
    creates++;
  };
  await expect(publish(pages, async () => ({ digest: 'b'.repeat(64) }))).rejects.toThrow('different bytes');
  expect(creates).toBe(0);
  await expect(publish(pages, async () => ({ problem: 'download failed' }))).rejects.toThrow(
    'download failed',
  );
  expect(creates).toBe(0);
  for (const invalid of [null, {}, [], [{ assets: [] }]])
    await expect(publish(invalid, async () => ({ digest: 'a'.repeat(64) }))).rejects.toThrow();
  expect(creates).toBe(0);
  await publish(pages, async () => ({ digest: 'a'.repeat(64) }));
  expect(creates).toBe(1);
});

test('client support checks enforce exact Node/Bun floors, peer dependencies, and truthful StitchKit claims', () => {
  assertClientSupport(VALID_CLIENT_README, CLIENT_SPEC);
  assertRootReadmeClientSupport(VALID_ROOT_README, CLIENT_SPEC);

  // Any understated or imprecise Node floor anywhere in the document fails, even beside a valid line.
  for (const understatedNode of [
    'Node ≥22',
    'Node >= 22',
    'Node 22+',
    'Node 22.0.0',
    'Node 22.3',
    'https://img.shields.io/badge/client-Node%20%E2%89%A522%20%7C%20Bun%20%E2%89%A51.4.4-339933',
  ]) {
    expect(() => assertClientSupport(`${VALID_CLIENT_README}\n${understatedNode}`, CLIENT_SPEC)).toThrow(
      'support floor',
    );
    expect(() =>
      assertRootReadmeClientSupport(`${VALID_ROOT_README}\n${understatedNode}`, CLIENT_SPEC),
    ).toThrow('support floor');
  }

  // Understated Bun floor fails in both READMEs.
  for (const understatedBun of ['Bun 1.4.0+', 'Bun 1.3.14+', 'Bun ≥1.4']) {
    expect(() => assertClientSupport(`${VALID_CLIENT_README}\n${understatedBun}`, CLIENT_SPEC)).toThrow(
      'support floor',
    );
    expect(() =>
      assertRootReadmeClientSupport(`${VALID_ROOT_README}\n${understatedBun}`, CLIENT_SPEC),
    ).toThrow('support floor');
  }

  // Omitting any required peer dependency in prose or install commands fails.
  expect(() =>
    assertClientSupport(
      'Install with `bun add @stitchwire/client stitchkit`.\nNode 22.3.0+ and Bun 1.4.4+; ESM only.',
      CLIENT_SPEC,
    ),
  ).toThrow('zod');
  expect(() =>
    assertClientSupport(
      'Install with `bun add @stitchwire/client zod`.\nNode 22.3.0+ and Bun 1.4.4+; ESM only.',
      CLIENT_SPEC,
    ),
  ).toThrow('stitchkit');
  expect(() =>
    assertClientSupport(
      VALID_CLIENT_README.replace('bun add @stitchwire/client stitchkit zod', 'bun add @stitchwire/client'),
      CLIENT_SPEC,
    ),
  ).toThrow('omits required peer dependencies: stitchkit, zod');
  expect(() =>
    assertRootReadmeClientSupport(
      VALID_ROOT_README.replace(
        'npm install @stitchwire/client stitchkit zod',
        'npm install @stitchwire/client',
      ),
      CLIENT_SPEC,
    ),
  ).toThrow('omits required peer dependencies: stitchkit, zod');

  // Claiming `@stitchwire/client` works without StitchKit fails while truthful contrasts pass.
  for (const falseClaim of [
    '`@stitchwire/client` works standalone without StitchKit for raw `invokeService`.',
    '`@stitchwire/client` works without StitchKit.',
    '`@stitchwire/client` does not require StitchKit.',
    'The client SDK requires no StitchKit.',
  ]) {
    expect(() => assertClientSupport(`${VALID_CLIENT_README}\n${falseClaim}`, CLIENT_SPEC)).toThrow(
      'stitchkit peer dependency',
    );
    expect(() => assertRootReadmeClientSupport(`${VALID_ROOT_README}\n${falseClaim}`, CLIENT_SPEC)).toThrow(
      'stitchkit peer dependency',
    );
  }
});
