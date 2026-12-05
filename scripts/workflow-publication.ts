import { basename } from 'node:path';
import { parseWorkflowRunId, watchWorkflowRun } from 'stitchdevkit/release/library';
import {
  type NpmPublicationDependencies,
  type TrustedNpmPackageSubject,
  type TrustedNpmSource,
  type VerifiedNpmPackageProvenance,
  verifyTrustedNpmPackages,
} from 'stitchdevkit/release/npm';
import { runBounded, saidLast } from './bounded-command.ts';
import { registryHasArchive } from './npm-release.ts';
import type { PublishedRelease } from './published-sdk.ts';

/** Extract the numeric workflow run id from a `gh workflow run` URL, bound to `repository`. */
export function parseDispatchedRunId(url: string, repository: string): number {
  const trimmed = url.trim();
  const prefix = `https://github.com/${repository}/actions/runs/`;
  if (!trimmed.startsWith(prefix)) {
    throw new Error(`missing dispatched workflow run URL: ${trimmed}`);
  }
  return parseWorkflowRunId(trimmed);
}

/** Dispatch the exact tag and wait for this run, even when another operator is publishing. */
async function dispatch(source: TrustedNpmSource, digest: string): Promise<void> {
  const started = await runBounded('gh', [
    'workflow',
    'run',
    'release.yml',
    '--repo',
    source.repository,
    '--ref',
    source.tag,
    '-f',
    `manifest_sha256=${digest}`,
  ]);
  if (started.exitCode !== 0)
    throw new Error(`release workflow dispatch failed: ${saidLast(started.stderr)}`);
  const url = new TextDecoder().decode(started.stdout).trim();
  const runId = parseDispatchedRunId(url, source.repository);
  console.log(`npm publisher: ${url}`);
  try {
    // Poll GitHub Actions REST API instead of `gh run watch` so long multi-job runs never hit
    // redraw output budgets and early post-dispatch HTTP 404 responses retry cleanly.
    await watchWorkflowRun({
      runId,
      cwd: process.cwd(),
      repository: source.repository,
      timeoutMs: 25 * 60_000,
      pollMs: 5_000,
    });
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    throw new Error(`npm publication failed at ${url}: ${detail}`, { cause: error });
  }
}

/** An independently versioned SDK retains the tag and commit of its first publication. */
export function originalTag(
  pkg: TrustedNpmPackageSubject,
  current: string,
  catalog: readonly PublishedRelease[],
): string {
  const archiveName = basename(pkg.archivePath);
  const tags = catalog
    .filter(
      (release) =>
        release.draft === false &&
        /^v\d+\.\d+\.\d+$/.test(release.tag_name) &&
        release.assets.some((asset) => asset.name === archiveName),
    )
    .map((release) => release.tag_name);
  return [current, ...tags].sort((a, b) => Bun.semver.order(a.slice(1), b.slice(1)))[0] ?? current;
}

/**
 * The directly approved first public release has registry signatures and no workflow provenance.
 * No newer package identity can use that exception.
 */
function isInitialPublicReleaseException(pkg: TrustedNpmPackageSubject, tag: string): boolean {
  return (
    tag === 'v0.58.0' &&
    ((pkg.name === 'stitchwire' && pkg.version === '0.58.0') ||
      (pkg.name === '@stitchwire/client' && pkg.version === '0.31.0'))
  );
}

async function resolveTagCommit(repository: string, tag: string): Promise<string> {
  const commit = await runBounded('gh', ['api', `repos/${repository}/commits/${tag}`, '--jq', '.sha']);
  const sha = new TextDecoder().decode(commit.stdout).trim();
  if (commit.exitCode !== 0 || !/^[a-f0-9]{40}$/.test(sha))
    throw new Error(`cannot resolve original npm release ${tag}`);
  return sha;
}

export interface CertifyNpmDependencies {
  readonly inspectPresent?: (pkg: TrustedNpmPackageSubject) => Promise<boolean>;
  readonly dispatchWorkflow?: (source: TrustedNpmSource, manifestDigest: string) => Promise<void>;
  readonly resolveCommit?: (repository: string, tag: string) => Promise<string>;
  readonly verifyProvenance?: (input: {
    readonly packages: readonly TrustedNpmPackageSubject[];
    readonly source: TrustedNpmSource;
    readonly dependencies?: NpmPublicationDependencies;
  }) => Promise<VerifiedNpmPackageProvenance[]>;
  readonly npmDependencies?: NpmPublicationDependencies;
}

/**
 * Attach per-package source overrides for packages reused from an earlier release tag and filter
 * out the immutable first public release (`v0.58.0`) that predates GitHub OIDC provenance.
 */
export async function prepareVerifiableSubjects(
  packages: readonly TrustedNpmPackageSubject[],
  source: TrustedNpmSource,
  catalog: readonly PublishedRelease[],
  resolveCommit: (repository: string, tag: string) => Promise<string> = resolveTagCommit,
): Promise<TrustedNpmPackageSubject[]> {
  const commits = new Map<string, string>();
  const subjects: TrustedNpmPackageSubject[] = [];
  for (const pkg of packages) {
    const tag = originalTag(pkg, source.tag, catalog);
    if (isInitialPublicReleaseException(pkg, tag)) continue;
    if (tag === source.tag) {
      subjects.push(pkg);
      continue;
    }
    let sha = commits.get(tag);
    if (sha === undefined) {
      sha = await resolveCommit(source.repository, tag);
      commits.set(tag, sha);
    }
    subjects.push({ ...pkg, source: { tag, sha } });
  }
  return subjects;
}

export async function certifyNpmPublication(
  packages: readonly TrustedNpmPackageSubject[],
  source: TrustedNpmSource,
  manifestDigest: string,
  catalog: readonly PublishedRelease[],
  write: boolean,
  deps: CertifyNpmDependencies = {},
): Promise<VerifiedNpmPackageProvenance[]> {
  const inspectPresent =
    deps.inspectPresent ?? ((pkg) => registryHasArchive(pkg, deps.npmDependencies?.fetch));
  const dispatchWorkflow = deps.dispatchWorkflow ?? dispatch;
  const resolveCommit = deps.resolveCommit ?? resolveTagCommit;
  const verifyProvenance = deps.verifyProvenance ?? verifyTrustedNpmPackages;

  const present = await Promise.all(packages.map((pkg) => inspectPresent(pkg)));
  async function verifyGroup(
    group: readonly TrustedNpmPackageSubject[],
  ): Promise<VerifiedNpmPackageProvenance[]> {
    const subjects = await prepareVerifiableSubjects(group, source, catalog, resolveCommit);
    if (subjects.length === 0) return [];
    const verified = await verifyProvenance({
      packages: subjects,
      source,
      ...(deps.npmDependencies ? { dependencies: deps.npmDependencies } : {}),
    });
    for (const entry of verified) {
      console.log(`${entry.name}@${entry.version} provenance ${entry.invocationId}`);
    }
    return verified;
  }

  if (!present.every(Boolean)) {
    if (!write) throw new Error('npm lacks a sealed release archive');
    // Refuse an already occupied identity before creating its missing sibling on a retry.
    const alreadyPublished = packages.filter((_, index) => present[index]);
    if (alreadyPublished.length > 0) await verifyGroup(alreadyPublished);
    await dispatchWorkflow(source, manifestDigest);
    for (const pkg of packages) {
      if (!(await inspectPresent(pkg))) throw new Error(`npm lacks ${pkg.name}@${pkg.version}`);
    }
  }
  return verifyGroup(packages);
}
