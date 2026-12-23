import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  type BuiltMacosApp,
  buildMacosApp,
  CLANG_PATH,
  type MacosCommandRunner,
} from 'stitchkit/service-host/macos';
import {
  BUNDLE_ID,
  BUNDLE_NAME,
  type BundlePlan,
  LAUNCHER_NAME,
  MINIMUM_MACOS,
} from './bundle-plan.ts';
import { runCommand } from './command.ts';

export type BundleSigning = {
  /** A Developer ID Application identity; the keychain's only one otherwise. */
  identity?: string;
  /** The team the bundle has to be signed by. */
  teamIdentifier?: string;
  /** Apple's timestamp: notarization requires it, and it needs Apple's server. */
  timestamp: boolean;
};

/** Compile the launcher and build the signed `StitchWire.app` around it in `outputDirectory`. */
export async function buildSignedBundle(
  outputDirectory: string,
  plan: BundlePlan,
  signing: BundleSigning,
  runner: MacosCommandRunner,
): Promise<BuiltMacosApp> {
  const work = mkdtempSync(join(tmpdir(), 'stitchwire-launcher-'));
  try {
    // Compile the exact source bytes the fingerprint was taken from, not whatever the file holds now.
    const source = join(work, `${LAUNCHER_NAME}.c`);
    const launcher = join(work, LAUNCHER_NAME);
    writeFileSync(source, plan.launcherSource);
    await runCommand(runner, CLANG_PATH, [...plan.compilerFlags, source, '-o', launcher]);
    return await buildMacosApp({
      outputDirectory,
      name: BUNDLE_NAME,
      bundleIdentifier: BUNDLE_ID,
      version: plan.version,
      program: { kind: 'file', path: launcher },
      executableName: LAUNCHER_NAME,
      presence: 'background',
      minimumSystemVersion: MINIMUM_MACOS,
      infoPlist: plan.infoPlist,
      icon: plan.icon,
      signing,
      runner,
    });
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}
