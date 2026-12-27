import { resolve } from 'node:path';
import {
  type VerifyInstallableReleaseOptions,
  verifyInstallableRelease,
} from 'stitchdevkit/release/installable';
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
import { product } from '../packages/client/src/product.ts';
import { processEnv } from '../packages/local-client/src/env.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { RELEASE_FILES, release } from './release/product.ts';

export const RELEASE_WORKFLOW_PATH = '.github/workflows/release.yml';

const packageManifest = z.object({
  name: z.string(),
  version: z.string(),
  private: z.literal(false).optional(),
  publishConfig: z.strictObject({ access: z.literal('public') }),
});

/** A sealed folder that verifies as the release of this checkout, and the npm archives in it. */
export type SealedPackages = {
  /** SHA-256 of `manifest.json`: what smoke accepted and the workflow is started with. */
  digest: string;
  /** Ids of the keys that signed it; none for a folder that is only proved. */
  signedWith: readonly string[];
  version: string;
  /** Every file the manifest lists. */
  files: Awaited<ReturnType<typeof verifyInstallableRelease>>['manifest']['assets'];
  packages: TrustedNpmPackageSubject[];
};

/** Both archives, each checked against the name and version it is published under. */
export async function sealedPackages(
  directory: string,
  options: Partial<Pick<VerifyInstallableReleaseOptions, 'unsigned' | 'product'>> = {},
): Promise<SealedPackages> {
  const { manifest, signedWith } = await verifyInstallableRelease({
    ...{ folder: directory, product },
    ...options,
  });
  if (manifest.version !== release.version)
    throw new Error(
      `the release is ${manifest.version}, and this source ${release.version}`,
    );
  const published = [
    { name: product.id, version: release.version, file: RELEASE_FILES.runtimePackage },
    {
      name: release.fields.client.package,
      version: release.fields.client.version,
      file: RELEASE_FILES.clientPackage,
    },
  ];
  const packages = await Promise.all(
    published.map(async ({ name, version, file }) => {
      const archivePath = resolve(directory, file);
      const contents = await Bun.file(archivePath).bytes();
      const listed = manifest.assets.find((asset) => asset.name === file);
      if (listed === undefined || listed.sha256 !== sha256(contents))
        throw new Error(`the release does not list this archive: ${file}`);
      const packed = (await new Bun.Archive(contents).files()).get(
        'package/package.json',
      );
      if (!packed || packed.size > 1024 * 1024)
        throw new Error(`missing or oversized manifest: ${file}`);
      const declared = packageManifest.parse(await packed.json());
      if (declared.name !== name || declared.version !== version)
        throw new Error(`archive must declare ${name}@${version}: ${file}`);
      return { name, version, archivePath, bytes: listed.bytes, sha256: listed.sha256 };
    }),
  );
  return {
    digest: sha256(await Bun.file(resolve(directory, 'manifest.json')).bytes()),
    signedWith,
    version: manifest.version,
    files: manifest.assets,
    packages,
  };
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

/** Build and verify the GitHub Actions OIDC source required by `--publish`. */
export function buildReleasePublishSource(
  sealed: Pick<SealedPackages, 'digest' | 'signedWith' | 'version'>,
  env: Readonly<Record<string, string | undefined>> = processEnv,
): TrustedNpmSource {
  if (sealed.signedWith.length === 0 || sealed.digest !== env.EXPECTED_MANIFEST) {
    throw new Error(
      'npm publication requires the signed, smoke-approved manifest and its tagged release workflow',
    );
  }
  const source: TrustedNpmSource = {
    repository: env.GITHUB_REPOSITORY ?? '',
    tag: `v${sealed.version}`,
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
  const sealed = await sealedPackages(directory);
  if (mode === '--publish') {
    const source = buildReleasePublishSource(sealed);
    await publishTrustedNpmPackages({ packages: sealed.packages, source });
  } else {
    await verifyPublishedPackages(sealed.packages);
  }
}
