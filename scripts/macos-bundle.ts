#!/usr/bin/env bun
/**
 * Build, sign and atomically install the macOS background launcher bundle (`StitchWire.app`).
 *
 * The bundle wraps StitchWire LaunchAgents with a thin compiled supervisor (`stitchwire-launcher`)
 * signed with a Developer ID Application certificate (fail-closed, no ad-hoc fallback). An installed
 * bundle is current only when its signature verifies and its recorded build fingerprint equals the one
 * the present inputs give, so a changed launcher, version or icon is rebuilt without `--force`.
 */
import { existsSync, mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import {
  createDefaultMacosCommandRunner,
  installMacosApp,
  type MacosBundleSwapAdapter,
  type MacosCommandRunner,
  notarizeMacosApp,
  type VerifiedBundleSignature,
  verifySignedBundle,
} from 'stitchkit/service-host/macos';
import { packageSignedBundleArchive } from './macos/archive.ts';
import { buildSignedBundle } from './macos/build.ts';
import {
  BUNDLE_ID,
  BUNDLE_NAME,
  type BundleOptions,
  type BundlePlan,
  FINGERPRINT_KEY,
  LAUNCHER_NAME,
  planBundle,
} from './macos/bundle-plan.ts';
import { DARWIN_ARCHITECTURES } from './runtime-assets.ts';

export type InstallOptions = BundleOptions & {
  installDir?: string;
  force?: boolean;
  identity?: string;
  /** A stored `xcrun notarytool` keychain profile: the bundle is notarized and stapled before it is installed. */
  notarizeProfile?: string;
};

/** `reason` says why the bundle is not the one the plan builds; null when it is. */
type InspectedBundle =
  | { reason: null; signature: VerifiedBundleSignature; fingerprint: string }
  | {
      reason: string;
      signature: VerifiedBundleSignature | null;
      fingerprint: string | null;
    };

export type BundleInstallResult = {
  state: 'current' | 'installed';
  /** Why it was built again; absent for a current one. */
  reason?: string;
  bundlePath: string;
  executablePath: string;
  fingerprint: string;
  cdHash: string;
  teamIdentifier: string;
};

/** The entry on disk, which on a case-insensitive volume may differ from the asked name in case only. */
function entryOnDisk(bundlePath: string): string | null {
  const parent = dirname(bundlePath);
  if (!existsSync(parent)) return null;
  const entries = readdirSync(parent);
  const name = basename(bundlePath);
  if (entries.includes(name)) return name;
  return entries.find((entry) => entry.toLowerCase() === name.toLowerCase()) ?? null;
}

/** The fingerprint a bundle records, or null for one that records none. */
async function readFingerprint(
  bundlePath: string,
  runner: MacosCommandRunner,
): Promise<string | null> {
  const plist = join(bundlePath, 'Contents/Info.plist');
  const { exitCode, stdout, stderr } = await runner.runCommand('/usr/bin/plutil', [
    '-extract',
    FINGERPRINT_KEY,
    'raw',
    '-o',
    '-',
    plist,
  ]);
  if (exitCode === 0) return stdout.trim();
  const detail = `${stdout}${stderr}`.trim();
  if (detail.includes('No value at that key path')) return null;
  throw new Error(`cannot read ${FINGERPRINT_KEY} of ${plist}: ${detail}`);
}

/** Compare what stands at `bundlePath` with what the plan builds; nothing is changed. */
// unused-export: read by release and operations tooling kept outside this repository
export async function inspectBundle(
  bundlePath: string,
  plan: BundlePlan,
  runner: MacosCommandRunner = createDefaultMacosCommandRunner(),
): Promise<InspectedBundle> {
  const entry = entryOnDisk(bundlePath);
  if (entry === null)
    return {
      reason: `${bundlePath} does not exist`,
      signature: null,
      fingerprint: null,
    };
  let signature: VerifiedBundleSignature;
  try {
    // A bundle installed before the hardened runtime was required still names the team to keep.
    signature = await verifySignedBundle({
      bundlePath,
      expectedBundleId: BUNDLE_ID,
      requireHardenedRuntime: false,
      runner,
    });
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    return {
      reason: `installed bundle failed verification: ${detail}`,
      signature: null,
      fingerprint: null,
    };
  }
  const fingerprint = await readFingerprint(bundlePath, runner);
  const expected = basename(bundlePath);
  if (entry !== expected)
    return {
      reason: `bundle directory name is ${entry}, expected ${expected}`,
      signature,
      fingerprint,
    };
  if (fingerprint !== plan.fingerprint)
    return {
      reason: `build inputs changed: installed fingerprint ${fingerprint ?? 'none'}, wanted ${plan.fingerprint}`,
      signature,
      fingerprint,
    };
  return { reason: null, signature, fingerprint };
}

/**
 * Ensure the bundle at `<installDir>/StitchWire.app` is the one the present inputs build: a current one
 * is left alone, anything else is built, signed, verified and swapped in, and the result says why.
 *
 * The signing team of the installed bundle is kept: macOS ties the Local Network permission to it, so
 * a bundle of another team would ask again. A keychain without that team is a refusal.
 */
export async function ensureSignedBundle(
  options: InstallOptions = {},
  deps: { runner?: MacosCommandRunner; swap?: Partial<MacosBundleSwapAdapter> } = {},
): Promise<BundleInstallResult> {
  const runner = deps.runner ?? createDefaultMacosCommandRunner();
  const plan = planBundle(options);
  const bundlePath = join(
    resolve(options.installDir ?? join(homedir(), 'Applications')),
    `${BUNDLE_NAME}.app`,
  );
  const place = {
    bundlePath,
    executablePath: join(bundlePath, 'Contents/MacOS', LAUNCHER_NAME),
    fingerprint: plan.fingerprint,
  };
  const installed = await inspectBundle(bundlePath, plan, runner);
  if (installed.reason === null && !options.force) {
    const { cdHash, teamIdentifier } = installed.signature;
    return { state: 'current', ...place, cdHash, teamIdentifier };
  }

  const work = mkdtempSync(join(tmpdir(), 'stitchwire-bundle-'));
  try {
    const built = await buildSignedBundle(
      join(work, 'build.noindex'),
      plan,
      {
        identity: options.identity,
        teamIdentifier: installed.signature?.teamIdentifier,
        timestamp: options.notarizeProfile !== undefined,
      },
      runner,
    );
    if (options.notarizeProfile !== undefined)
      await notarizeMacosApp({
        path: built.appPath,
        credentials: { keychainProfile: options.notarizeProfile },
        runner,
      });
    const { signature } = await installMacosApp({
      bundlePath,
      bundleIdentifier: BUNDLE_ID,
      source: built.appPath,
      teamIdentifier: built.signature.teamIdentifier,
      // launchd owns the launcher's process: whoever installs the bundle reloads the jobs.
      running: 'leave',
      // The decision is made above; the same build under a wrongly cased name still has to be replaced.
      force: true,
      runner,
      adapter: deps.swap,
    });
    return {
      state: 'installed',
      reason: installed.reason ?? 'forced',
      ...place,
      cdHash: signature.cdHash,
      teamIdentifier: signature.teamIdentifier,
    };
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  if (process.platform !== 'darwin') {
    throw new Error('macos-bundle.ts can only build macOS .app bundles on darwin');
  }
  const { values } = parseArgs({
    args: Bun.argv.slice(2),
    options: {
      'install-dir': { type: 'string' },
      'out-archive': { type: 'string' },
      arch: { type: 'string' },
      'notarize-profile': { type: 'string' },
      identity: { type: 'string' },
      version: { type: 'string' },
      force: { type: 'boolean', default: false },
    },
  });
  const build = {
    identity: values.identity,
    version: values.version,
    notarizeProfile: values['notarize-profile'],
  };
  if (values['out-archive'] !== undefined) {
    const rawArch = values.arch ?? (process.arch === 'arm64' ? 'arm64' : 'x64');
    const arch = DARWIN_ARCHITECTURES.find((known) => known === rawArch);
    if (arch === undefined) {
      throw new Error(
        `unsupported --arch '${rawArch}' (supported: ${DARWIN_ARCHITECTURES.join(', ')})`,
      );
    }
    const packaged = await packageSignedBundleArchive({
      ...build,
      outArchive: values['out-archive'],
      arch,
    });
    console.log(JSON.stringify(packaged, null, 2));
  } else {
    const result = await ensureSignedBundle({
      ...build,
      installDir: values['install-dir'],
      force: values.force,
    });
    console.log(JSON.stringify(result, null, 2));
  }
}
