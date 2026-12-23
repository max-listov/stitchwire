/**
 * What `StitchWire.app` is built from — launcher source, compiler flags, Info.plist and icon — and the
 * fingerprint of exactly those inputs, which the bundle records in its Info.plist. Info.plist is sealed by
 * the code signature, so a verified bundle's fingerprint is the one it was built with.
 */

import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { APPLE_ICON_TILE_PX } from 'stitchkit/service-host/macos';
import { z } from 'zod';
import type { DarwinArchitecture } from '../runtime-assets.ts';

export const BUNDLE_NAME = 'StitchWire';
export const BUNDLE_ID = 'com.stitchwire.app';
export const LAUNCHER_NAME = 'stitchwire-launcher';
export const FINGERPRINT_KEY = 'StitchWireBuildFingerprint';
/** The oldest macOS the Bun runtime itself runs on. Without a pin `clang` targets the building Mac's own version. */
export const MINIMUM_MACOS = '13.0';

const ROOT = resolve(import.meta.dir, '../..');
export const LAUNCHER_SOURCE = join(ROOT, 'contrib/launchd/stitchwire-launcher.c');
const BRAND_MARK = join(ROOT, 'docs/assets/stitchwire-mark.png');
const COMPILER_FLAGS = [
  '-O2',
  '-Wall',
  '-Wextra',
  '-Werror',
  `-mmacosx-version-min=${MINIMUM_MACOS}`,
];
const TILE_COLOR = '#FBF2EC';
/** The mark fills its own picture edge to edge, so the tile leaves it room to breathe. */
const MARK_INSET_PX = 48;

export type BundleOptions = {
  version?: string;
  sourceFile?: string;
  /** Compile the launcher for another Mac; the building one's architecture otherwise. */
  arch?: DarwinArchitecture;
};

export type BundlePlan = {
  version: string;
  launcherSource: Buffer;
  compilerFlags: string[];
  /** Entries of ours beside those every app bundle has. */
  infoPlist: Record<string, string>;
  icon: { kind: 'svg'; svg: string; applySquircleFrame: true; backgroundColor: string };
  fingerprint: string;
};

const VersionedManifestSchema = z.object({ version: z.string().min(1) });

function packageVersion(root = ROOT): string {
  const manifest = VersionedManifestSchema.safeParse(
    JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')),
  );
  if (!manifest.success) {
    throw new Error('package.json does not declare a string version', {
      cause: manifest.error,
    });
  }
  return manifest.data.version;
}

function brandIcon(): BundlePlan['icon'] {
  const span = APPLE_ICON_TILE_PX - MARK_INSET_PX * 2;
  const mark = readFileSync(BRAND_MARK).toString('base64');
  return {
    kind: 'svg',
    svg: `<svg xmlns="http://www.w3.org/2000/svg" width="${APPLE_ICON_TILE_PX}" height="${APPLE_ICON_TILE_PX}"><image href="data:image/png;base64,${mark}" x="${MARK_INSET_PX}" y="${MARK_INSET_PX}" width="${span}" height="${span}"/></svg>`,
    applySquircleFrame: true,
    backgroundColor: TILE_COLOR,
  };
}

/** Each input is hashed with its label and length, so two different input sets never give one byte stream. */
export function buildFingerprint(
  parts: ReadonlyArray<readonly [string, string | Buffer]>,
): string {
  const hash = createHash('sha256');
  for (const [label, value] of parts) {
    const bytes = typeof value === 'string' ? Buffer.from(value) : value;
    hash.update(`${label}\0${bytes.length}\0`);
    hash.update(bytes);
  }
  return hash.digest('hex');
}

export function planBundle(options: BundleOptions = {}): BundlePlan {
  const version = options.version ?? packageVersion();
  const launcherSource = readFileSync(options.sourceFile ?? LAUNCHER_SOURCE);
  const compilerFlags = [
    ...COMPILER_FLAGS,
    ...(options.arch === undefined
      ? []
      : ['-arch', options.arch === 'arm64' ? 'arm64' : 'x86_64']),
  ];
  const infoPlist = {
    NSLocalNetworkUsageDescription:
      'StitchWire runs background agent connections and local-network checks on macOS.',
  };
  const icon = brandIcon();
  const fingerprint = buildFingerprint([
    ['launcher', launcherSource],
    ['compiler-flags', JSON.stringify(compilerFlags)],
    ['bundle', JSON.stringify([BUNDLE_ID, BUNDLE_NAME, LAUNCHER_NAME, version])],
    ['info-plist', JSON.stringify(infoPlist)],
    ['icon', JSON.stringify(icon)],
  ]);
  return {
    version,
    launcherSource,
    compilerFlags,
    infoPlist: { ...infoPlist, [FINGERPRINT_KEY]: fingerprint },
    icon,
    fingerprint,
  };
}
