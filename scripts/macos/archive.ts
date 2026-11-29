/**
 * Package a signed (and optionally Apple-notarized and stapled) `Stitchwire.app` bundle as a
 * portable `.tar.gz` archive for a target Darwin architecture (`arm64` or `x64`).
 */
import { mkdirSync, mkdtempSync, renameSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { sha256 } from '../../packages/runtime/src/config/io.ts';
import type { DarwinArchitecture } from '../runtime-assets.ts';
import { type BundleOptions, type BundlePlan, planBundle } from './bundle-plan.ts';
import { type CodesignDetails, formatCodesignSummary, runStrict, verifySignedBundle } from './codesign.ts';

export function archCFlags(arch: DarwinArchitecture): string[] {
  return ['-arch', arch === 'arm64' ? 'arm64' : 'x86_64'];
}

export type ArchiveBundleOptions = BundleOptions & {
  arch: DarwinArchitecture;
  outArchive: string;
  notarizeProfile?: string;
};

export type PackagedBundleArchive = {
  archive: string;
  arch: DarwinArchitecture;
  bundleId: string;
  fingerprint: string;
  bytes: number;
  sha256: string;
  cdHash: string | null;
  codesignSummary: string;
  notarized: boolean;
};

export type ArchiveDeps = {
  build: (
    destinationApp: string,
    plan: BundlePlan,
    identity?: string | null,
    installedTeam?: string | null,
    options?: { hardenedRuntime?: boolean; timestamp?: boolean },
  ) => CodesignDetails;
  verify?: (appPath: string, expectedBundleId: string) => CodesignDetails;
  run?: (argv: string[], label: string, env?: Record<string, string | undefined>) => string;
};

function runWithEnv(argv: string[], label: string, env?: Record<string, string | undefined>): string {
  if (env === undefined) return runStrict(argv, label);
  const result = Bun.spawnSync(argv, {
    env: { ...process.env, ...env },
    stdout: 'pipe',
    stderr: 'pipe',
  });
  if (result.exitCode !== 0) {
    const detail = `${result.stdout.toString()}${result.stderr.toString()}`.trim();
    throw new Error(`${label} failed (exit ${result.exitCode}): ${detail || 'no output'}`);
  }
  return result.stdout.toString().trim();
}

/** Submit `appPath` to Apple notarization using a stored `notarytool` keychain profile, then staple and validate. */
export function notarizeAndStapleBundle(
  appPath: string,
  profile: string,
  run: (argv: string[], label: string, env?: Record<string, string | undefined>) => string = runWithEnv,
): void {
  const trimmed = profile.trim();
  if (trimmed.length === 0) throw new Error('notarize profile must be a non-empty keychain profile name');
  const work = mkdtempSync(join(tmpdir(), 'stitchwire-notarize.noindex-'));
  try {
    const zipPath = join(work, 'bundle.zip');
    run(['ditto', '-c', '-k', '--keepParent', appPath, zipPath], 'ditto');
    run(
      ['xcrun', 'notarytool', 'submit', zipPath, '--keychain-profile', trimmed, '--wait'],
      'xcrun notarytool submit',
    );
    run(['xcrun', 'stapler', 'staple', appPath], 'xcrun stapler staple');
    run(['xcrun', 'stapler', 'validate', appPath], 'xcrun stapler validate');
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

/**
 * Build, sign (with Hardened Runtime), optionally notarize/staple, pack as `.tar.gz` without AppleDouble
 * metadata, and verify the archive by round-trip extraction and `verifySignedBundle`.
 */
export async function packageSignedBundleArchive(
  options: ArchiveBundleOptions,
  deps: ArchiveDeps,
): Promise<PackagedBundleArchive> {
  const run = deps.run ?? runWithEnv;
  const verify = deps.verify ?? verifySignedBundle;
  const outArchive = resolve(options.outArchive);
  const plan = planBundle({
    ...options,
    extraCFlags: [...archCFlags(options.arch), ...(options.extraCFlags ?? [])],
  });
  // Keep staging inside *.noindex so Spotlight and LaunchServices never register intermediate bundles.
  const work = mkdtempSync(join(tmpdir(), 'stitchwire-archive.noindex-'));
  try {
    const stageDir = join(work, 'stage');
    const verifyDir = join(work, 'verify');
    mkdirSync(stageDir, { recursive: true });
    mkdirSync(verifyDir, { recursive: true });
    const appDirName = `${plan.bundleName}.app`;
    const stagedApp = join(stageDir, appDirName);
    const notarized = options.notarizeProfile !== undefined;
    deps.build(stagedApp, plan, options.identity, null, {
      hardenedRuntime: true,
      timestamp: notarized,
    });
    if (options.notarizeProfile !== undefined) {
      notarizeAndStapleBundle(stagedApp, options.notarizeProfile, run);
    }
    const tmpArchive = join(work, 'bundle.tar.gz');
    // COPYFILE_DISABLE prevents macOS tar from emitting AppleDouble `._*` entries that break codesign verification.
    run(['tar', '-czf', tmpArchive, '-C', stageDir, appDirName], 'tar create', { COPYFILE_DISABLE: '1' });
    run(['tar', '-xzf', tmpArchive, '-C', verifyDir], 'tar extract');
    const details = verify(join(verifyDir, appDirName), plan.bundleId);

    mkdirSync(dirname(outArchive), { recursive: true });
    const stagedOut = `${outArchive}.${process.pid}.tmp`;
    await Bun.write(stagedOut, Bun.file(tmpArchive));
    renameSync(stagedOut, outArchive);
    const bytes = await Bun.file(outArchive).bytes();
    return {
      archive: outArchive,
      arch: options.arch,
      bundleId: plan.bundleId,
      fingerprint: plan.fingerprint,
      bytes: statSync(outArchive).size,
      sha256: sha256(bytes),
      cdHash: details.cdHash,
      codesignSummary: formatCodesignSummary(details),
      notarized,
    };
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}
