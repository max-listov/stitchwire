import { expect, test } from 'bun:test';
import { createHash, createPublicKey } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { ProductDescriptionSchema } from 'stitchkit/products';
import { product } from '../packages/client/src/product.ts';
import { DEFAULT_REPO } from '../scripts/installer/cli.ts';
import { githubRepository } from '../scripts/pack-runtime-package.ts';
import { releasePublicKey } from '../scripts/release-signature.ts';

const root = resolve(import.meta.dir, '..');

test('the description names the repository and the key the standalone installer uses', () => {
  const manifest = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8'));
  expect<string>(product.repository).toBe(githubRepository(manifest));
  expect<string>(product.repository).toBe(DEFAULT_REPO);
  expect(
    Object.values(product.publicKeys).map((pem) =>
      createPublicKey(pem).export({ format: 'jwk' }),
    ),
  ).toEqual([{ kty: 'OKP', crv: 'Ed25519', x: releasePublicKey() }]);
});

test('the description is what an installer of any product reads, with no field of its own', () => {
  expect<unknown>(ProductDescriptionSchema.strict().parse(product)).toEqual(product);
});

test('a key is named by its own digest, so an id cannot drift from the key it names', () => {
  for (const [id, pem] of Object.entries(product.publicKeys)) {
    const der = createPublicKey(pem).export({ type: 'spki', format: 'der' });
    expect(id).toBe(createHash('sha256').update(der).digest('hex').slice(0, 16));
  }
});

test('the release key is written once: the installer sources and the release scripts derive it', () => {
  const raw = releasePublicKey();
  for (const file of [
    'scripts/build-installer.ts',
    'scripts/release-signature.ts',
    'scripts/installer/main.ts',
  ])
    expect({
      file,
      holds: readFileSync(resolve(root, file), 'utf8').includes(raw),
    }).toEqual({
      file,
      holds: false,
    });
});
