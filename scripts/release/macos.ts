/**
 * What a Mac gets from a release: the program, and beside it the small signed app that gives the node's
 * service its name, its icon and its rights in macOS. The program in that app is StitchKit's launcher,
 * `stitchwire-launcher`, which starts the agent with the one command written into it, when the same team
 * signed the agent.
 */

import { readFileSync } from 'node:fs';
import { mkdir } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { runNativeCommand } from 'stitchkit/process';
import {
  type BuiltMacosApp,
  buildMacosApp,
  type MacosCommandRunner,
} from 'stitchkit/service-host/macos';
import {
  PROCESS_PRODUCT,
  SERVICE_LAUNCH,
  SERVICE_NAMES,
  type ServiceNames,
} from '../../packages/runtime/src/macos/identity.ts';
import { RELEASE_VERSION } from '../../packages/runtime/src/release-version.ts';
import { buildProgram, type Signing, type System } from './program.ts';

/** The oldest macOS the Bun inside the program runs on. */
export const MINIMUM_MACOS = '13.0';

const ASSETS = resolve(import.meta.dir, '../../docs/assets');
/** Both pictures are finished macOS tiles with their margins and, on a source build, the DEV badge. */
const RELEASE_ICON = join(ASSETS, 'stitchwire-app-icon.png');
const SOURCE_BUILD_ICON = join(ASSETS, 'stitchwire-app-icon-dev.png');

type AppOptions = Signing & {
  /** Default: the version of this checkout. */
  version?: string;
  /** Default: the names of the installed service; a trial beside it has its own. */
  names?: ServiceNames;
  runner?: MacosCommandRunner;
};

/** Build and sign the app in `outputDirectory`; it runs on both processors. */
export function buildServiceApp(
  outputDirectory: string,
  options: AppOptions,
): Promise<BuiltMacosApp> {
  const { version = RELEASE_VERSION, identity, release, runner } = options;
  const { names = SERVICE_NAMES } = options;
  return buildMacosApp({
    outputDirectory,
    name: `${names.app} Service`,
    bundleIdentifier: names.bundleId,
    version,
    program: {
      kind: 'launcher',
      product: PROCESS_PRODUCT,
      programIdentifiers: [names.programId],
      ...SERVICE_LAUNCH,
    },
    presence: 'background',
    minimumSystemVersion: MINIMUM_MACOS,
    infoPlist: {
      NSLocalNetworkUsageDescription:
        'StitchWire runs background agent connections and local-network checks on macOS.',
    },
    icon: {
      kind: 'png',
      bytes: new Uint8Array(readFileSync(release ? RELEASE_ICON : SOURCE_BUILD_ICON)),
      applySquircleFrame: false,
    },
    signing: { identity, timestamp: release },
    ...(runner && { runner }),
  });
}

/** Both of them in one folder, as a release archive holds them and as the service is installed from. */
export async function buildMacosRelease(
  outputDirectory: string,
  options: AppOptions & { system: System; build?: string },
): Promise<{ app: string; program: string; inputs: readonly string[] }> {
  const { system, build, names = SERVICE_NAMES, ...signing } = options;
  const [{ appPath }, { path, inputs }] = await Promise.all([
    buildServiceApp(outputDirectory, { ...signing, names }),
    buildProgram({
      ...{ ...signing, system, identifier: names.programId },
      ...(build && { build }),
      outputPath: join(outputDirectory, PROCESS_PRODUCT),
    }),
  ]);
  return { app: appPath, program: path, inputs };
}

/** Without `COPYFILE_DISABLE` macOS tar adds `._*` entries, which break the signature of the app. */
export async function packFolder(folder: string, archive: string): Promise<void> {
  await mkdir(dirname(archive), { recursive: true });
  const packed = await runNativeCommand({
    executable: '/usr/bin/tar',
    args: ['-czf', archive, '-C', folder, '.'],
    timeoutMs: 120_000,
    maxOutputBytes: 64 * 1024,
    capture: true,
    envPolicy: 'declared-only',
    env: { PATH: '/usr/bin:/bin', COPYFILE_DISABLE: '1' },
  });
  if (packed.exitCode !== 0)
    throw new Error(
      `cannot pack ${folder}: ${new TextDecoder().decode(packed.stderr).trim()}`,
    );
}
