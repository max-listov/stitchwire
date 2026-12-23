/**
 * Build a signed, optionally notarized `StitchWire.app` and package it as a portable `.tar.gz` archive for one Darwin
 * architecture (`arm64` or `x64`).
 */

import { mkdirSync, mkdtempSync, renameSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import {
  createDefaultMacosCommandRunner,
  type MacosCommandRunner,
  notarizeMacosApp,
  verifySignedBundle,
} from 'stitchkit/service-host/macos';
import { sha256 } from '../../packages/runtime/src/config/io.ts';
import type { DarwinArchitecture } from '../runtime-assets.ts';
import { buildSignedBundle } from './build.ts';
import { BUNDLE_ID, type BundleOptions, planBundle } from './bundle-plan.ts';
import { runCommand } from './command.ts';

export type ArchiveBundleOptions = BundleOptions & {
  arch: DarwinArchitecture;
  outArchive: string;
  identity?: string;
  notarizeProfile?: string;
};

export type PackagedBundleArchive = {
  archive: string;
  arch: DarwinArchitecture;
  fingerprint: string;
  bytes: number;
  sha256: string;
  cdHash: string;
  teamIdentifier: string;
  notarized: boolean;
};

/**
 * Build and sign, optionally notarize, pack without AppleDouble metadata, and verify the signature of
 * what the archive unpacks to: the archive is written to its place only after that.
 */
export async function packageSignedBundleArchive(
  options: ArchiveBundleOptions,
  runner: MacosCommandRunner = createDefaultMacosCommandRunner(),
): Promise<PackagedBundleArchive> {
  const outArchive = resolve(options.outArchive);
  const plan = planBundle(options);
  const notarized = options.notarizeProfile !== undefined;
  const work = mkdtempSync(join(tmpdir(), 'stitchwire-archive-'));
  try {
    // `.noindex` keeps Spotlight from offering the intermediate bundles as installed apps.
    const stage = join(work, 'stage.noindex');
    const unpacked = join(work, 'unpacked.noindex');
    mkdirSync(unpacked);
    const built = await buildSignedBundle(
      stage,
      plan,
      { identity: options.identity, timestamp: notarized },
      runner,
    );
    if (options.notarizeProfile !== undefined)
      await notarizeMacosApp({
        path: built.appPath,
        credentials: { keychainProfile: options.notarizeProfile },
        runner,
      });
    const appName = built.appPath.slice(stage.length + 1);
    const packed = join(work, 'bundle.tar.gz');
    // COPYFILE_DISABLE keeps macOS tar from adding `._*` entries, which break the signature.
    await runCommand(runner, '/usr/bin/tar', ['-czf', packed, '-C', stage, appName], {
      env: { COPYFILE_DISABLE: '1' },
    });
    await runCommand(runner, '/usr/bin/tar', ['-xzf', packed, '-C', unpacked]);
    const signature = await verifySignedBundle({
      bundlePath: join(unpacked, appName),
      expectedBundleId: BUNDLE_ID,
      expectedTeamId: built.signature.teamIdentifier,
      runner,
    });

    const bytes = await Bun.file(packed).bytes();
    mkdirSync(dirname(outArchive), { recursive: true });
    const stagedOut = `${outArchive}.${process.pid}.tmp`;
    await Bun.write(stagedOut, bytes);
    renameSync(stagedOut, outArchive);
    return {
      archive: outArchive,
      arch: options.arch,
      fingerprint: plan.fingerprint,
      bytes: bytes.byteLength,
      sha256: sha256(bytes),
      cdHash: signature.cdHash,
      teamIdentifier: signature.teamIdentifier,
      notarized,
    };
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}
