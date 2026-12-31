/**
 * `stitchwire` compiled into one file for one system: the command line, the agent and the broker. A
 * service runs the same file under the name of its process, so nothing has to be on the machine first.
 */

import { resolve } from 'node:path';
import { SERVER_COUNTRY_EMBEDDED_FILE, serverCountryDatabasePath } from 'stitchkit/geo';
import { type BuiltBunProgram, buildBunProgram } from 'stitchkit/service-host';
import type { MacosCommandRunner } from 'stitchkit/service-host/macos';
import { SERVICE_PROGRAM_ID } from '../../packages/runtime/src/macos/identity.ts';
import { assertArtifactPrivacy } from '../artifact-privacy.ts';
import { RUNTIME_EXTERNALS } from '../runtime-externals.ts';

const ENTRY = resolve(import.meta.dir, '../../packages/runtime/src/cli/main.ts');

/** The systems a release has a program for. */
export const SYSTEMS = [
  'darwin-arm64',
  'darwin-x64',
  'linux-arm64',
  'linux-x64',
] as const;
export type System = (typeof SYSTEMS)[number];
export const isMacos = (system: System): boolean => system.startsWith('darwin-');

/** The system this machine is. */
export function thisSystem(): System {
  const name = `${process.platform}-${process.arch}`;
  const system = SYSTEMS.find((known) => known === name);
  if (system === undefined) throw new Error(`there is no program for ${name}`);
  return system;
}

/** Who signs what a Mac runs. */
export type Signing = {
  /** A Developer ID Application identity; the keychain's only one otherwise. */
  identity?: string;
  /**
   * A release has Apple's timestamp, which notarization requires and Apple's server gives, and the plain
   * icon. Any other build shows by its icon that it came from a source checkout.
   */
  release: boolean;
};

export type ProgramOptions = Signing & {
  system: System;
  outputPath: string;
  /** Default: the identifier of the installed program; a trial beside it has its own. */
  identifier?: string;
  /** SemVer build metadata: the program calls itself `<version>+<build>`. A release has none. */
  build?: string;
  runner?: MacosCommandRunner;
};

/**
 * Compile the program, and sign the one of a Mac. Bun writes the path of every module into it, relative
 * to the current directory: from inside the checkout no path of this machine gets there, and from
 * elsewhere the privacy check refuses the build.
 */
export async function buildProgram(options: ProgramOptions): Promise<BuiltBunProgram> {
  const { system, outputPath, release, identity, build, runner } = options;
  const { identifier = SERVICE_PROGRAM_ID } = options;
  const geoDb = serverCountryDatabasePath();
  if (geoDb === undefined) {
    throw new Error('stitchkit/geo server-country.mmdb.gz is missing from node_modules');
  }
  const built = await buildBunProgram({
    ...{ entry: ENTRY, outputPath, target: `bun-${system}`, external: RUNTIME_EXTERNALS },
    files: { [SERVER_COUNTRY_EMBEDDED_FILE]: geoDb },
    ...(isMacos(system) && {
      signing: { identifier, timestamp: release, ...(identity && { identity }) },
    }),
    define: {
      ...(build && { STITCHWIRE_BUILD: JSON.stringify(build) }),
      STITCHWIRE_BUILD_KIND: JSON.stringify(
        release && build === undefined ? 'release' : 'development',
      ),
    },
    ...(runner && { runner }),
  });
  await assertArtifactPrivacy(built.path, 'compiled');
  return built;
}
