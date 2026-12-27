import { expect, test } from 'bun:test';
import { createHash, createPublicKey } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { ProductDescriptionSchema } from 'stitchkit/products';
import { product } from '../packages/client/src/product.ts';
import { githubRepository } from '../scripts/pack-runtime-package.ts';

const root = resolve(import.meta.dir, '..');

test('the description names the repository of this package', () => {
  const manifest = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8'));
  expect<string>(product.repository).toBe(githubRepository(manifest));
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
