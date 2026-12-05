import { expect, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import {
  NpmPublicationError,
  sha512Integrity,
  type TrustedNpmPackageSubject,
  type TrustedNpmSource,
} from 'stitchdevkit/release/npm';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { auditContent } from '../scripts/content-audit.ts';
import {
  buildReleasePublishSource,
  RELEASE_WORKFLOW_PATH,
  registryHasArchive,
  verifyPublishedPackages,
} from '../scripts/npm-release.ts';
import { assertPublicationBoundaries } from '../scripts/publication-guard.ts';
import type { PublishedRelease } from '../scripts/published-sdk.ts';
import {
  certifyNpmPublication,
  parseDispatchedRunId,
  prepareVerifiableSubjects,
} from '../scripts/workflow-publication.ts';

const name = '@stitchwire/client';
const version = '1.2.3';
const body = 'sample archive';
const integrity = sha512Integrity(new TextEncoder().encode(body));
const tarball = 'https://registry.npmjs.org/@stitchwire/client/-/client-1.2.3.tgz';

async function withSampleArchive(run: (subject: TrustedNpmPackageSubject) => Promise<void>): Promise<void> {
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
    expect(await registryHasArchive(pkg, async () => new Response(null, { status: 404 }))).toBe(false);
    await expect(registryHasArchive(pkg, async () => new Response(null, { status: 503 }))).rejects.toThrow(
      '503',
    );
    await expect(registryHasArchive(pkg, registry('changed bytes'))).rejects.toMatchObject({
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

test('buildReleasePublishSource enforces signed schema-4 manifest and GitHub OIDC context', () => {
  const digest = 'a'.repeat(64);
  const sha = '1'.repeat(40);
  const release = {
    directory: '/tmp/release',
    digest,
    listed: new Map(),
    manifest: {
      schema: 4 as const,
      candidate: { version: '0.60.0' },
    },
  } as unknown as Parameters<typeof buildReleasePublishSource>[0];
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
    buildReleasePublishSource(release, { ...validEnv, EXPECTED_MANIFEST: 'b'.repeat(64) }),
  ).toThrow('signed, smoke-approved manifest');
  expect(() => buildReleasePublishSource(release, { ...validEnv, GITHUB_ACTIONS: 'false' })).toThrow(
    NpmPublicationError,
  );
  expect(() => buildReleasePublishSource(release, { ...validEnv, NPM_TOKEN: 'npm_ambient_secret' })).toThrow(
    NpmPublicationError,
  );
  expect(() =>
    buildReleasePublishSource(release, {
      ...validEnv,
      GITHUB_WORKFLOW_REF: 'example/project/.github/workflows/other.yml@refs/tags/v0.60.0',
    }),
  ).toThrow(NpmPublicationError);
});

test('workflow certification attaches reused SDK origin tags, honors v0.58.0 exception only, and guards retries', async () => {
  const currentSha = '1'.repeat(40);
  const earlierSha = '2'.repeat(40);
  const source: TrustedNpmSource = {
    repository: 'example/project',
    tag: 'v0.61.0',
    sha: currentSha,
    workflowPath: RELEASE_WORKFLOW_PATH,
  };
  const runtime: TrustedNpmPackageSubject = {
    name: 'stitchwire',
    version: '0.61.0',
    archivePath: '/tmp/stitchwire-0.61.0.tgz',
    bytes: 10,
    sha256: 'a'.repeat(64),
  };
  const reusedSdk: TrustedNpmPackageSubject = {
    name: '@stitchwire/client',
    version: '0.32.1',
    archivePath: '/tmp/stitchwire-client-0.32.1.tgz',
    bytes: 12,
    sha256: 'b'.repeat(64),
  };
  const catalog: PublishedRelease[] = [
    {
      tag_name: 'v0.60.0',
      draft: false,
      assets: [{ name: 'stitchwire-client-0.32.1.tgz' }],
    },
  ];

  const subjects = await prepareVerifiableSubjects(
    [runtime, reusedSdk],
    source,
    catalog,
    async (_repo, tag) => {
      expect(tag).toBe('v0.60.0');
      return earlierSha;
    },
  );
  expect(subjects).toEqual([runtime, { ...reusedSdk, source: { tag: 'v0.60.0', sha: earlierSha } }]);

  // Historical v0.58.0 exception applies only to the exact first public release pair.
  const initialPair: TrustedNpmPackageSubject[] = [
    { ...runtime, version: '0.58.0', archivePath: '/tmp/stitchwire-0.58.0.tgz' },
    { ...reusedSdk, version: '0.31.0', archivePath: '/tmp/stitchwire-client-0.31.0.tgz' },
  ];
  expect(
    await prepareVerifiableSubjects(initialPair, { ...source, tag: 'v0.58.0' }, [], async () => currentSha),
  ).toEqual([]);
  expect(
    await prepareVerifiableSubjects(
      [{ ...reusedSdk, version: '0.31.1', archivePath: '/tmp/stitchwire-client-0.31.1.tgz' }],
      { ...source, tag: 'v0.58.0' },
      [],
      async () => currentSha,
    ),
  ).toHaveLength(1);

  // Missing archive under verify-only refuses without dispatching.
  let dispatched = 0;
  await expect(
    certifyNpmPublication([runtime, reusedSdk], source, 'c'.repeat(64), catalog, false, {
      inspectPresent: async (pkg) => pkg.name === reusedSdk.name,
      dispatchWorkflow: async () => {
        dispatched += 1;
      },
    }),
  ).rejects.toThrow('npm lacks a sealed release archive');
  expect(dispatched).toBe(0);

  // Partial retry verifies already-present sibling BEFORE dispatching workflow.
  const order: string[] = [];
  let runtimePresent = false;
  await certifyNpmPublication([runtime, reusedSdk], source, 'c'.repeat(64), catalog, true, {
    inspectPresent: async (pkg) => (pkg.name === reusedSdk.name ? true : runtimePresent),
    resolveCommit: async () => earlierSha,
    dispatchWorkflow: async () => {
      order.push('dispatch');
      runtimePresent = true;
    },
    verifyProvenance: async ({ packages }) => {
      order.push(`verify:${packages.map((pkg) => pkg.name).join(',')}`);
      return packages.map((pkg) => ({
        name: pkg.name,
        version: pkg.version,
        integrity: `sha512-${'A'.repeat(86)}==`,
        sha512: 'f'.repeat(128),
        invocationId: 'https://github.com/example/project/actions/runs/1/attempts/1',
        attestationUrl: `https://registry.npmjs.org/-/npm/v1/attestations/${pkg.name}@${pkg.version}`,
        repository: source.repository,
        workflowPath: RELEASE_WORKFLOW_PATH,
        workflowRef: `refs/tags/${pkg.source?.tag ?? source.tag}`,
        sha: pkg.source?.sha ?? source.sha,
      }));
    },
  });
  expect(order).toEqual(['verify:@stitchwire/client', 'dispatch', 'verify:stitchwire,@stitchwire/client']);
});

test('stitchdevkit stays in root devDependencies only and passes publication boundaries', async () => {
  const root = resolve(import.meta.dir, '..');
  const rootManifest = (await Bun.file(join(root, 'package.json')).json()) as {
    dependencies?: Record<string, string>;
    devDependencies?: Record<string, string>;
  };
  expect(rootManifest.devDependencies?.stitchdevkit).toBe('0.303.0');
  expect(rootManifest.dependencies?.stitchdevkit).toBeUndefined();
  await assertPublicationBoundaries(root);
});

test('parseDispatchedRunId validates repository origin and parses numeric run ids via stitchdevkit', () => {
  expect(
    parseDispatchedRunId('https://github.com/example/project/actions/runs/987654321\n', 'example/project'),
  ).toBe(987654321);
  expect(() =>
    parseDispatchedRunId('https://github.com/other/project/actions/runs/987654321', 'example/project'),
  ).toThrow('missing dispatched workflow run URL');
  expect(() =>
    parseDispatchedRunId('https://github.com/example/project/actions/runs/not-a-number', 'example/project'),
  ).toThrow();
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
    expect(await auditContent(directory, [{ label: 'control', literal: 'absent-marker' }], true)).toEqual([]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
