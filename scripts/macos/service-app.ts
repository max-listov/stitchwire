/**
 * `StitchWire Service.app`: the small signed app that gives the node's service its name, its icon and
 * its rights in macOS. The program in it is StitchKit's launcher, which starts what launchd names.
 */

import { readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import {
  type BuiltMacosApp,
  buildMacosApp,
  type MacosCommandRunner,
} from 'stitchkit/service-host/macos';
import { z } from 'zod';
import {
  BUN_TEAM_ID,
  SERVICE_APP_NAME,
  SERVICE_BUNDLE_ID,
} from '../../packages/runtime/src/macos/identity.ts';

/** The oldest macOS the Bun runtime itself runs on. */
export const MINIMUM_MACOS = '13.0';

const ROOT = resolve(import.meta.dir, '../..');
/** Both pictures are finished macOS tiles with their margins and, on a source build, the DEV badge. */
const RELEASE_ICON = join(ROOT, 'docs/assets/stitchwire-app-icon.png');
const SOURCE_BUILD_ICON = join(ROOT, 'docs/assets/stitchwire-app-icon-dev.png');

export type ServiceAppOptions = {
  /** Default: the version of this checkout. */
  version?: string;
  /** A Developer ID Application identity; the keychain's only one otherwise. */
  identity?: string;
  /**
   * A release has the plain icon and Apple's timestamp, which notarization requires and Apple's server
   * gives. Any other build shows by its icon that it came from a source checkout.
   */
  release: boolean;
};

const VersionedManifestSchema = z.object({ version: z.string().min(1) });

function packageVersion(): string {
  const manifest = JSON.parse(readFileSync(join(ROOT, 'package.json'), 'utf8'));
  return VersionedManifestSchema.parse(manifest).version;
}

/** Build and sign the app in `outputDirectory`; it runs on both Darwin architectures. */
export function buildServiceApp(
  outputDirectory: string,
  options: ServiceAppOptions,
  runner: MacosCommandRunner,
): Promise<BuiltMacosApp> {
  const { version = packageVersion(), identity, release } = options;
  return buildMacosApp({
    outputDirectory,
    name: `${SERVICE_APP_NAME} Service`,
    bundleIdentifier: SERVICE_BUNDLE_ID,
    version,
    program: { kind: 'launcher', otherTeams: [BUN_TEAM_ID] },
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
    runner,
  });
}
