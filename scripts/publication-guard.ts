import { resolve } from 'node:path';
import { z } from 'zod';
import { publishableClientManifest } from './build-client.ts';
import { assertClientSupport, assertRootReadmeClientSupport } from './client-support.ts';
import {
  buildRuntimePackageManifest,
  RootManifestSchema,
} from './pack-runtime-package.ts';

const ManifestFields = z.record(z.string(), z.unknown());
const SourceManifest = z.object({ name: z.string(), private: z.literal(true) });
const ClientSupportFields = z.object({
  engines: z.object({ node: z.string().min(1), bun: z.string().min(1) }),
  peerDependencies: z.record(z.string(), z.string().min(1)),
});
const PublishableManifest = z
  .object({
    name: z.string(),
    version: z.string().regex(/^\d+\.\d+\.\d+$/),
    license: z.literal('MIT'),
    files: z.array(z.string()).min(1),
    publishConfig: z.object({ access: z.literal('public') }),
    repository: z.object({ type: z.literal('git'), url: z.string().min(1) }),
  })
  .refine(
    (manifest) => !('private' in manifest),
    'a publishable manifest carries no private field',
  );

const versionedClientArchive = /stitchwire-client-\d+\.\d+\.\d+\.tgz/i;
const volatileDependencyClaim = /\b(?:StitchKit|SDK)\s*\d+\.\d+\.\d+\b/i;

/** Packed instructions must survive the next release without naming yesterday's artifact. */
export async function assertClientDocumentationCurrent(root: string): Promise<void> {
  const readme = await Bun.file(resolve(root, 'packages/client/README.md')).text();
  if (versionedClientArchive.test(readme))
    throw new Error('Client README must not pin a versioned StitchWire archive filename');
  if (volatileDependencyClaim.test(readme))
    throw new Error(
      'Client README must derive SDK and StitchKit versions from package metadata',
    );
  if (!readme.includes('bun add @stitchwire/client'))
    throw new Error('Client README must include the public package install recipe');
}

/**
 * Two packages reach npm, `@stitchwire/client` and `stitchwire`, and neither from a source manifest.
 *
 * Every manifest in the tree — the root and all four workspaces — is `private: true`, so `npm publish`
 * or `bun publish` run anywhere in the checkout refuses before it packs. The publishable manifests are
 * written by the build into `dist/`: the client by `build-client.ts`, the runtime by
 * `pack-runtime-package.ts`. This guard checks both halves from the same functions the build uses.
 */
function assertNoDevkitInDependencyFields(
  manifest: Record<string, unknown>,
  label: string,
  fields: readonly string[],
): void {
  for (const field of fields) {
    const section = manifest[field];
    if (section && typeof section === 'object' && 'stitchdevkit' in section) {
      throw new Error(`${label} must not declare stitchdevkit in ${field}`);
    }
  }
}

export async function assertPublicationBoundaries(root: string): Promise<void> {
  const read = async (path: string) =>
    ManifestFields.parse(await Bun.file(resolve(root, path)).json());
  const rootManifest = await read('package.json');
  SourceManifest.parse(rootManifest);
  assertNoDevkitInDependencyFields(rootManifest, 'package.json', [
    'dependencies',
    'peerDependencies',
    'optionalDependencies',
  ]);
  for (const path of [
    'packages/client/package.json',
    'packages/contracts/package.json',
    'packages/local-client/package.json',
    'packages/runtime/package.json',
  ]) {
    const workspaceManifest = await read(path);
    SourceManifest.parse(workspaceManifest);
    assertNoDevkitInDependencyFields(workspaceManifest, path, [
      'dependencies',
      'devDependencies',
      'peerDependencies',
      'optionalDependencies',
    ]);
  }
  const clientSource = await read('packages/client/package.json');
  const clientManifest = publishableClientManifest({
    ...clientSource,
    private: clientSource.private,
  });
  const client = PublishableManifest.parse(clientManifest);
  const clientSupport = ClientSupportFields.parse(clientManifest);
  assertNoDevkitInDependencyFields(clientManifest, 'publishable @stitchwire/client', [
    'dependencies',
    'devDependencies',
    'peerDependencies',
    'optionalDependencies',
  ]);
  if (client.name !== '@stitchwire/client')
    throw new Error('The publishable client is @stitchwire/client');
  const runtimeManifest = buildRuntimePackageManifest(
    RootManifestSchema.parse(rootManifest),
  );
  const runtime = PublishableManifest.parse(runtimeManifest);
  assertNoDevkitInDependencyFields(runtimeManifest, 'publishable stitchwire', [
    'dependencies',
    'devDependencies',
    'peerDependencies',
    'optionalDependencies',
  ]);
  if (runtime.name !== 'stitchwire')
    throw new Error('The publishable runtime is stitchwire');
  await assertClientDocumentationCurrent(root);
  const clientReadme = await Bun.file(resolve(root, 'packages/client/README.md')).text();
  const rootReadme = await Bun.file(resolve(root, 'README.md')).text();
  if (volatileDependencyClaim.test(rootReadme))
    throw new Error(
      'Root README must derive SDK and StitchKit versions from package metadata',
    );
  assertClientSupport(clientReadme, clientSupport);
  assertRootReadmeClientSupport(rootReadme, clientSupport);
}

if (import.meta.main) {
  await assertPublicationBoundaries(resolve(import.meta.dir, '..'));
  if (process.argv.includes('--publish'))
    throw new Error(
      'Use the explicit release workflow to publish; publication-guard never publishes',
    );
  console.log(
    'publication guard: every source manifest private; @stitchwire/client and stitchwire publishable only from dist/',
  );
}
