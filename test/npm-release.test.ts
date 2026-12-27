import { expect, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import {
  NpmPublicationError,
  sha512Integrity,
  type TrustedNpmPackageSubject,
} from 'stitchdevkit/release/npm';
import { z } from 'zod';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { auditContent } from '../scripts/content-audit.ts';
import {
  buildReleasePublishSource,
  RELEASE_WORKFLOW_PATH,
  registryHasArchive,
  verifyPublishedPackages,
} from '../scripts/npm-release.ts';
import { assertPublicationBoundaries } from '../scripts/publication-guard.ts';

const name = '@stitchwire/client';
const version = '1.2.3';
const body = 'sample archive';
const integrity = sha512Integrity(new TextEncoder().encode(body));
const tarball = 'https://registry.npmjs.org/@stitchwire/client/-/client-1.2.3.tgz';

async function withSampleArchive(
  run: (subject: TrustedNpmPackageSubject) => Promise<void>,
): Promise<void> {
  const directory = await mkdtemp(join(tmpdir(), 'wire-npm-subject-'));
  try {
    const archivePath = join(directory, 'stitchwire-client-1.2.3.tgz');
    await Bun.write(archivePath, body);
    await run({
      name,
      version,
      archivePath,
      bytes: body.length,
      sha256: sha256(body),
    });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

test('anonymous registry checks distinguish absence, failed reads and occupied mismatches', async () => {
  await withSampleArchive(async (pkg) => {
    function registry(archive: string, url = tarball) {
      return async (request: string | URL) =>
        String(request) === tarball
          ? new Response(archive)
          : Response.json({ name, version, dist: { tarball: url, integrity } });
    }
    expect(await registryHasArchive(pkg, registry(body))).toBe(true);
    expect(
      await registryHasArchive(pkg, async () => new Response(null, { status: 404 })),
    ).toBe(false);
    await expect(
      registryHasArchive(pkg, async () => new Response(null, { status: 503 })),
    ).rejects.toThrow('503');
    await expect(
      registryHasArchive(pkg, registry('changed bytes')),
    ).rejects.toMatchObject({
      code: 'registry-tarball-mismatch',
    });
    await expect(
      registryHasArchive(pkg, registry(body, 'https://example.org/archive')),
    ).rejects.toMatchObject({ code: 'registry-identity-mismatch' });
    await expect(
      registryHasArchive(pkg, async (request) =>
        String(request) === tarball
          ? new Response(null, { status: 404 })
          : Response.json({ name, version, dist: { tarball, integrity } }),
      ),
    ).rejects.toMatchObject({ code: 'registry-metadata-only' });

    await expect(verifyPublishedPackages([pkg], registry(body))).resolves.toBeUndefined();
    await expect(
      verifyPublishedPackages([pkg], async () => new Response(null, { status: 404 })),
    ).rejects.toThrow(`npm lacks ${name}@${version}`);
  });
});

test('buildReleasePublishSource enforces a signed manifest and GitHub OIDC context', () => {
  const digest = 'a'.repeat(64);
  const sha = '1'.repeat(40);
  const release = { digest, signedWith: ['key'], version: '0.60.0' };
  const validEnv = {
    EXPECTED_MANIFEST: digest,
    GITHUB_ACTIONS: 'true',
    GITHUB_REPOSITORY: 'example/project',
    GITHUB_REF: 'refs/tags/v0.60.0',
    GITHUB_SHA: sha,
    GITHUB_WORKFLOW_REF: `example/project/${RELEASE_WORKFLOW_PATH}@refs/tags/v0.60.0`,
    ACTIONS_ID_TOKEN_REQUEST_URL: 'https://token.actions.githubusercontent.com/oidc',
    ACTIONS_ID_TOKEN_REQUEST_TOKEN: 'oidc-bearer-token',
  };

  expect(buildReleasePublishSource(release, validEnv)).toEqual({
    repository: 'example/project',
    tag: 'v0.60.0',
    sha,
    workflowPath: RELEASE_WORKFLOW_PATH,
  });

  expect(() =>
    buildReleasePublishSource({ ...release, signedWith: [] }, validEnv),
  ).toThrow('signed, smoke-approved manifest');
  expect(() =>
    buildReleasePublishSource(release, {
      ...validEnv,
      EXPECTED_MANIFEST: 'b'.repeat(64),
    }),
  ).toThrow('signed, smoke-approved manifest');
  expect(() =>
    buildReleasePublishSource(release, { ...validEnv, GITHUB_ACTIONS: 'false' }),
  ).toThrow(NpmPublicationError);
  expect(() =>
    buildReleasePublishSource(release, { ...validEnv, NPM_TOKEN: 'npm_ambient_secret' }),
  ).toThrow(NpmPublicationError);
  expect(() =>
    buildReleasePublishSource(release, {
      ...validEnv,
      GITHUB_WORKFLOW_REF:
        'example/project/.github/workflows/other.yml@refs/tags/v0.60.0',
    }),
  ).toThrow(NpmPublicationError);
});

test('stitchdevkit stays in root devDependencies only and passes publication boundaries', async () => {
  const root = resolve(import.meta.dir, '..');
  const rootManifest = z
    .object({
      dependencies: z.record(z.string(), z.string()).optional(),
      devDependencies: z.record(z.string(), z.string()).optional(),
    })
    .parse(await Bun.file(join(root, 'package.json')).json());
  expect(rootManifest.devDependencies?.stitchdevkit).toMatch(
    /^(\d+\.\d+\.\d+|file:\.\/vendor\/stitchdevkit\/.+\.tgz)$/,
  );
  expect(rootManifest.dependencies?.stitchdevkit).toBeUndefined();
  await assertPublicationBoundaries(root);
});

test('the release audit inspects package entries inside nested dist directories', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'wire-packed-audit-'));
  try {
    const file = join(directory, 'dist/package.tgz');
    const archive = new Bun.Archive(
      { 'package/package.json': '{}', 'package/dist/index.js': 'example-deny-marker' },
      { compress: 'gzip' },
    );
    await Bun.write(file, await archive.blob());
    const rules = [{ label: 'control', literal: 'example-deny-marker' }];
    expect(await auditContent(directory, rules, true)).toContainEqual({
      path: 'dist/package.tgz!/package/dist/index.js',
      label: 'control',
      offset: 0,
    });
    expect(
      await auditContent(
        directory,
        [{ label: 'control', literal: 'absent-marker' }],
        true,
      ),
    ).toEqual([]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
