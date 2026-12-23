import { resolve } from 'node:path';
import {
  assertGithubOidcPublishContext,
  inspectRegistryPackage,
  NpmPublicationError,
  type NpmRegistryFetch,
  publishTrustedNpmPackages,
  type TrustedNpmPackageSubject,
  type TrustedNpmSource,
} from 'stitchdevkit/release/npm';
import { z } from 'zod';
import { processEnv } from '../packages/local-client/src/env.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { verifyReleaseSet } from './candidate-manifest.ts';

export const RELEASE_WORKFLOW_PATH = '.github/workflows/release.yml';

const packageManifest = z.object({
  name: z.string(),
  version: z.string(),
  private: z.literal(false).optional(),
  publishConfig: z.strictObject({ access: z.literal('public') }),
});

/** Extract and validate the sealed runtime and client npm package subjects from a release set. */
// unused-export: read by release and operations tooling kept outside this repository
export async function releasePackages(
  release: ReturnType<typeof verifyReleaseSet>,
): Promise<TrustedNpmPackageSubject[]> {
  const packages: TrustedNpmPackageSubject[] = [];
  for (const file of release.files) {
    if (file.role !== 'runtime-package' && file.role !== 'client') continue;
    const sdk = file.role === 'client';
    const name = sdk ? release.manifest.client.package : 'stitchwire';
    const version = sdk ? release.manifest.client.version : release.manifest.version;
    const archivePath = resolve(release.directory, file.file);
    const contents = await Bun.file(archivePath).bytes();
    if (sha256(contents) !== file.sha256)
      throw new Error(`sealed archive changed: ${file.file}`);
    const archive = await new Bun.Archive(contents).files();
    const packed = archive.get('package/package.json');
    if (!packed || packed.size > 1024 * 1024)
      throw new Error(`missing or oversized manifest: ${file.file}`);
    const declared = packageManifest.parse(await packed.json());
    if (declared.name !== name || declared.version !== version)
      throw new Error(`archive must declare ${name}@${version}: ${file.file}`);
    packages.push({ name, version, archivePath, bytes: file.bytes, sha256: file.sha256 });
  }
  return packages;
}

/** Check whether npm already serves byte-identical archive bytes; refuse occupied mismatches. */
export async function registryHasArchive(
  subject: TrustedNpmPackageSubject,
  fetchImpl?: NpmRegistryFetch,
): Promise<boolean> {
  const inspection = await inspectRegistryPackage({
    subject,
    ...(fetchImpl ? { fetch: fetchImpl } : {}),
  });
  // An occupied version with a missing tarball or different bytes is terminal; never publish over it.
  if (inspection.status === 'metadata-only') {
    throw new NpmPublicationError('registry-metadata-only', inspection.detail);
  }
  if (inspection.status === 'tarball-mismatch') {
    throw new NpmPublicationError('registry-tarball-mismatch', inspection.detail);
  }
  return inspection.status === 'verified';
}

/** Assert every sealed release archive is already present and byte-identical in npm. */
export async function verifyPublishedPackages(
  packages: readonly TrustedNpmPackageSubject[],
  fetchImpl?: NpmRegistryFetch,
): Promise<void> {
  const present = await Promise.all(
    packages.map((pkg) => registryHasArchive(pkg, fetchImpl)),
  );
  for (const [index, pkg] of packages.entries()) {
    if (!present[index]) throw new Error(`npm lacks ${pkg.name}@${pkg.version}`);
  }
}

/** What the publication source is built from: the verdict on the manifest and the version it names. */
type PublishedRelease = Pick<ReturnType<typeof verifyReleaseSet>, 'digest' | 'signed'> & {
  manifest: { version: string };
};

/** Build and verify the GitHub Actions OIDC source required by `--publish`. */
export function buildReleasePublishSource(
  release: PublishedRelease,
  env: Readonly<Record<string, string | undefined>> = processEnv,
): TrustedNpmSource {
  if (!release.signed || release.digest !== env.EXPECTED_MANIFEST) {
    throw new Error(
      'npm publication requires the signed, smoke-approved manifest and its tagged release workflow',
    );
  }
  const source: TrustedNpmSource = {
    repository: env.GITHUB_REPOSITORY ?? '',
    tag: `v${release.manifest.version}`,
    sha: env.GITHUB_SHA ?? '',
    workflowPath: RELEASE_WORKFLOW_PATH,
  };
  assertGithubOidcPublishContext({ source, env });
  return source;
}

if (import.meta.main) {
  const [directory, mode] = process.argv.slice(2);
  if (!directory || !['--publish', '--verify-only'].includes(mode ?? ''))
    throw new Error(
      'usage: npm-release <sealed release directory> --publish|--verify-only',
    );
  const release = verifyReleaseSet(directory);
  const packages = await releasePackages(release);
  if (mode === '--publish') {
    const source = buildReleasePublishSource(release);
    await publishTrustedNpmPackages({ packages, source });
  } else {
    await verifyPublishedPackages(packages);
  }
}
