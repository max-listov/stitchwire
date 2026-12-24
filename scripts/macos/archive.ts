/** Build the signed, optionally notarized service app and pack it as the release's `.tar.gz`. */

import { mkdirSync, mkdtempSync, renameSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import {
  createDefaultMacosCommandRunner,
  type MacosCommandRunner,
  notarizeMacosApp,
  verifySignedBundle,
} from 'stitchkit/service-host/macos';
import { sha256 } from '../../packages/runtime/src/config/io.ts';
import { SERVICE_BUNDLE_ID } from '../../packages/runtime/src/macos/identity.ts';
import { runCommand } from './command.ts';
import { buildServiceApp, type ServiceAppOptions } from './service-app.ts';

export type ServiceAppArchiveOptions = Omit<ServiceAppOptions, 'release'> & {
  outArchive: string;
  /** A stored `xcrun notarytool` keychain profile: Apple checks the app before it is packed. */
  notarizeProfile?: string;
};

export type ServiceAppArchive = {
  archive: string;
  bytes: number;
  sha256: string;
  cdHash: string;
  teamIdentifier: string;
  notarized: boolean;
};

/**
 * Pack without AppleDouble metadata and verify the signature of what the archive unpacks to: the
 * archive is written to its place only after that.
 */
export async function packServiceApp(
  options: ServiceAppArchiveOptions,
  runner: MacosCommandRunner = createDefaultMacosCommandRunner(),
): Promise<ServiceAppArchive> {
  const { notarizeProfile, ...build } = options;
  const outArchive = resolve(options.outArchive);
  const notarized = notarizeProfile !== undefined;
  const work = mkdtempSync(join(tmpdir(), 'stitchwire-archive-'));
  try {
    // `.noindex` keeps Spotlight from offering the intermediate apps as installed ones.
    const stage = join(work, 'stage.noindex');
    const unpacked = join(work, 'unpacked.noindex');
    mkdirSync(unpacked);
    const built = await buildServiceApp(stage, { ...build, release: notarized }, runner);
    if (notarizeProfile !== undefined)
      await notarizeMacosApp({
        path: built.appPath,
        credentials: { keychainProfile: notarizeProfile },
        runner,
      });
    const appName = basename(built.appPath);
    const packed = join(work, 'app.tar.gz');
    // COPYFILE_DISABLE keeps macOS tar from adding `._*` entries, which break the signature.
    await runCommand(runner, '/usr/bin/tar', ['-czf', packed, '-C', stage, appName], {
      env: { COPYFILE_DISABLE: '1' },
    });
    await runCommand(runner, '/usr/bin/tar', ['-xzf', packed, '-C', unpacked]);
    const signature = await verifySignedBundle({
      bundlePath: join(unpacked, appName),
      expectedBundleId: SERVICE_BUNDLE_ID,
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
