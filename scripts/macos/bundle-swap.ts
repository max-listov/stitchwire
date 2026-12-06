/**
 * Atomic replacement of an installed macOS bundle by a verified candidate. The swap is
 * `renameatx_np(..., RENAME_SWAP)`; a candidate that fails verification after the swap is swapped
 * back, and one whose rollback failed too is kept with a recovery marker, because it may hold the
 * only copy of the previous bundle. What "verified" means is the caller's: this module knows no
 * signature and no fingerprint.
 */
import { dlopen, FFIType, ptr, read } from 'bun:ffi';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  realpathSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { constants, homedir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { errnoOf } from '../../packages/local-client/src/errno.ts';

/** Left in a staging candidate whose rollback failed: that candidate may hold the only copy of the old bundle. */
export const RECOVERY_MARKER = 'RECOVERY';

export const LSREGISTER_PATH =
  '/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister';
/** Best-effort ceiling on `lsregister` calls so a stalled LaunchServices daemon cannot hang bundle installs. */
const LSREGISTER_TIMEOUT_MS = 15_000;

export type BundleLaunchServicesOps = {
  register?: (appPath: string) => void;
  unregister?: (appPath: string) => void;
};

export type StagingRootOptions = {
  watchedDirs?: readonly string[];
  cachesDir?: string;
  deviceId?: (path: string) => number;
};

export type ReplaceThroughStagingOptions = {
  exchange?: (staged: string, installed: string) => void;
  bundleId?: string;
  staging?: StagingRootOptions;
  ls?: BundleLaunchServicesOps;
};

function resolveTargetPath(appPath: string): string {
  if (!existsSync(appPath)) return appPath;
  try {
    return realpathSync(appPath);
  } catch {
    return appPath;
  }
}

/** Best-effort LaunchServices registration (`lsregister -f`) of a macOS bundle path. */
export function registerLaunchServicesBundle(appPath: string): void {
  if (process.platform !== 'darwin') return;
  try {
    if (!existsSync(LSREGISTER_PATH)) return;
    Bun.spawnSync([LSREGISTER_PATH, '-f', resolveTargetPath(appPath)], {
      stdout: 'ignore',
      stderr: 'ignore',
      timeout: LSREGISTER_TIMEOUT_MS,
    });
  } catch {
    // Best-effort LaunchServices recovery: never mask a primary install or rollback failure.
  }
}

/** Best-effort LaunchServices unregister (`lsregister -u`) of a temporary or displaced macOS bundle path. */
export function unregisterLaunchServicesBundle(appPath: string): void {
  if (process.platform !== 'darwin') return;
  try {
    if (!existsSync(LSREGISTER_PATH)) return;
    Bun.spawnSync([LSREGISTER_PATH, '-u', resolveTargetPath(appPath)], {
      stdout: 'ignore',
      stderr: 'ignore',
      timeout: LSREGISTER_TIMEOUT_MS,
    });
  } catch {
    // Best-effort cleanup: never fail an already-committed install or notarization step.
  }
}

const defaultLaunchServicesOps: Required<BundleLaunchServicesOps> = {
  register: registerLaunchServicesBundle,
  unregister: unregisterLaunchServicesBundle,
};

function safeCall(fn: ((appPath: string) => void) | undefined, appPath: string): void {
  if (fn === undefined) return;
  try {
    fn(appPath);
  } catch {
    // Best-effort LaunchServices calls must never mask a primary swap error or cause false BundleRollbackFailed.
  }
}

function canonicalPath(targetPath: string): string {
  const resolved = resolve(targetPath);
  if (!existsSync(resolved)) return resolved;
  try {
    return realpathSync(resolved);
  } catch {
    return resolved;
  }
}

function existingAncestor(targetPath: string): string {
  let current = resolve(targetPath);
  while (!existsSync(current)) {
    const parent = dirname(current);
    if (parent === current) break;
    current = parent;
  }
  return current;
}

/**
 * Choose a same-volume staging root outside LaunchServices-watched `~/Applications` and `/Applications`
 * without creating any directory before confirming matching `st_dev`. Falls back to
 * `<installed>.install.noindex` for other volumes, unwatched directories or omitted `bundleId`.
 */
export function resolveStagingRoot(
  installed: string,
  bundleId?: string,
  options: StagingRootOptions = {},
): string {
  const appsDir = dirname(installed);
  const fallback = `${installed}.install.noindex`;
  if (
    bundleId === undefined ||
    bundleId.length === 0 ||
    bundleId === '.' ||
    bundleId === '..' ||
    bundleId.includes('/') ||
    bundleId.includes('\\') ||
    bundleId.includes('\0')
  ) {
    return fallback;
  }
  const watched = (options.watchedDirs ?? [join(homedir(), 'Applications'), '/Applications']).map(
    canonicalPath,
  );
  const normalizedAppsDir = canonicalPath(appsDir);
  const isWatched = watched.some(
    (dir) => normalizedAppsDir === dir || normalizedAppsDir.startsWith(dir.endsWith('/') ? dir : `${dir}/`),
  );
  if (!isWatched) return fallback;
  const preferred = join(
    options.cachesDir ?? join(homedir(), 'Library', 'Caches'),
    bundleId,
    'install.noindex',
  );
  const deviceId = options.deviceId ?? ((targetPath: string) => statSync(targetPath).dev);
  try {
    if (deviceId(existingAncestor(preferred)) === deviceId(existingAncestor(appsDir))) {
      return preferred;
    }
  } catch {
    return fallback;
  }
  return fallback;
}

/**
 * A swap whose verification failed and whose rollback failed too. Only this means a candidate may hold
 * the only copy of the previous bundle; any other error, an `AggregateError` from elsewhere included,
 * leaves the installed bundle where it was.
 */
export class BundleRollbackFailed extends AggregateError {
  override name = 'BundleRollbackFailed';
}

export function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function errnoName(code: number): string {
  return Object.entries(constants.errno).find(([, value]) => value === code)?.[0] ?? `errno ${code}`;
}

export function exchangeBundles(staged: string, installed: string): void {
  const libc = dlopen('/usr/lib/libSystem.B.dylib', {
    renameatx_np: {
      args: [FFIType.i32, FFIType.ptr, FFIType.i32, FFIType.ptr, FFIType.u32],
      returns: FFIType.i32,
    },
    __error: { args: [], returns: FFIType.ptr },
  });
  const next = Buffer.from(`${staged}\0`);
  const current = Buffer.from(`${installed}\0`);
  try {
    // Darwin: AT_FDCWD = -2; RENAME_SWAP = 2.
    if (libc.symbols.renameatx_np(-2, ptr(next), -2, ptr(current), 2) !== 0) {
      const location = libc.symbols.__error();
      const code = location === null ? -1 : read.i32(location, 0);
      throw new Error(
        `Atomic bundle exchange failed (renameatx_np: ${errnoName(code)}); installed bundle was retained`,
      );
    }
  } finally {
    libc.close();
  }
}

/** Exact on-disk directory entry matching `installed` (including case-only matches on APFS), or null. */
export function findInstalledEntryName(installed: string): string | null {
  const parent = dirname(installed);
  if (!existsSync(parent)) return null;
  const expected = basename(installed);
  const entries = readdirSync(parent);
  if (entries.includes(expected)) return expected;
  const lower = expected.toLowerCase();
  return entries.find((entry) => entry.toLowerCase() === lower) ?? null;
}

export function installVerifiedBundle(
  staged: string,
  installed: string,
  verify: (path: string) => void,
  exchange = exchangeBundles,
  ls: BundleLaunchServicesOps = defaultLaunchServicesOps,
): void {
  verify(staged);
  const expectedName = basename(installed);
  const actualName = findInstalledEntryName(installed);
  if (actualName !== null && actualName !== expectedName) {
    // On case-insensitive APFS, RENAME_SWAP keeps the existing directory entry's casing.
    // Unregister the old-case bundle before moving it aside into staging, rename the verified
    // candidate into place with exact casing, and roll back (with best-effort LS recovery outside
    // the file rollback try) if verification fails.
    const existing = join(dirname(installed), actualName);
    const backup = `${staged}.prev`;
    safeCall(ls.unregister, existing);
    try {
      renameSync(existing, backup);
    } catch (cause) {
      safeCall(ls.register, existing);
      throw cause;
    }
    try {
      renameSync(staged, installed);
    } catch (cause) {
      try {
        renameSync(backup, existing);
      } catch (rollback) {
        throw new BundleRollbackFailed(
          [cause, rollback],
          `Bundle installation and rollback failed; the previous bundle is at ${backup}`,
          { cause },
        );
      }
      // Outside the rollback try so an LS refresh error never causes a false BundleRollbackFailed.
      safeCall(ls.register, existing);
      throw cause;
    }
    try {
      verify(installed);
      const installedName = findInstalledEntryName(installed);
      if (installedName !== expectedName) {
        throw new Error(
          `installed bundle directory is ${installedName ?? 'missing'}, expected ${expectedName}`,
        );
      }
    } catch (cause) {
      try {
        renameSync(installed, staged);
        renameSync(backup, existing);
      } catch (rollback) {
        throw new BundleRollbackFailed(
          [cause, rollback],
          `Bundle verification and rollback failed; the previous bundle is at ${backup}`,
          { cause },
        );
      }
      // Outside the rollback try so an LS refresh error never causes a false BundleRollbackFailed.
      safeCall(ls.register, existing);
      throw cause;
    }
    try {
      safeCall(ls.unregister, backup);
      rmSync(backup, { recursive: true, force: true });
    } finally {
      safeCall(ls.register, installed);
    }
    return;
  }

  const replacing = actualName !== null;
  if (replacing) {
    safeCall(ls.unregister, installed);
    try {
      exchange(staged, installed);
    } catch (cause) {
      safeCall(ls.register, installed);
      throw cause;
    }
  } else {
    renameSync(staged, installed);
  }
  try {
    verify(installed);
  } catch (cause) {
    try {
      if (replacing) exchange(staged, installed);
      else renameSync(installed, staged);
    } catch (rollback) {
      throw new BundleRollbackFailed(
        [cause, rollback],
        `Bundle verification and rollback failed; ${replacing ? 'the previous bundle is' : 'the rejected bundle is'} at ${replacing ? staged : installed}`,
        { cause },
      );
    }
    // Outside the rollback try so an LS refresh error never causes a false BundleRollbackFailed.
    if (replacing) safeCall(ls.register, installed);
    throw cause;
  }
  try {
    safeCall(ls.unregister, staged);
    if (replacing) rmSync(staged, { recursive: true, force: true });
  } finally {
    safeCall(ls.register, installed);
  }
}

/** A candidate left by a failed rollback is never deleted or built over: an operator restores from it first. */
function refuseOverRecovery(stagingRoot: string): void {
  for (const entry of readdirSync(stagingRoot)) {
    if (existsSync(join(stagingRoot, entry, RECOVERY_MARKER))) {
      throw new Error(
        `refusing to install: ${join(stagingRoot, entry)} holds a bundle kept for recovery (${RECOVERY_MARKER}); restore or remove it first`,
      );
    }
  }
}

/** Remove the staging root only once no other run's candidate is inside it. */
function removeIfEmpty(directory: string): void {
  try {
    rmdirSync(directory);
  } catch (error) {
    const code = errnoOf(error);
    if (code !== 'ENOTEMPTY' && code !== 'ENOENT') throw error;
  }
}

/**
 * Build a candidate inside a same-volume staging root (outside LaunchServices-watched
 * `~/Applications` and `/Applications` when possible, otherwise `<installed>.install.noindex`)
 * and swap it in. Each run owns only its own candidate directory, so concurrent runs never delete
 * each other's work; a candidate whose rollback failed is kept with a recovery marker, and every
 * later run refuses until an operator has dealt with it.
 */
export function replaceThroughStaging(
  installed: string,
  build: (staged: string) => void,
  verify: (path: string) => void,
  options: ReplaceThroughStagingOptions = {},
): void {
  const exchange = options.exchange ?? exchangeBundles;
  const ls = options.ls ?? defaultLaunchServicesOps;
  const fallbackRoot = `${installed}.install.noindex`;
  const stagingRoot = resolveStagingRoot(installed, options.bundleId, options.staging);
  if (existsSync(stagingRoot)) refuseOverRecovery(stagingRoot);
  if (stagingRoot !== fallbackRoot && existsSync(fallbackRoot)) refuseOverRecovery(fallbackRoot);
  mkdirSync(stagingRoot, { recursive: true });
  const work = mkdtempSync(join(stagingRoot, 'candidate-'));
  const staged = join(work, 'Candidate.app');
  let keepForRecovery = false;
  try {
    build(staged);
    installVerifiedBundle(staged, installed, verify, exchange, ls);
  } catch (error) {
    if (error instanceof BundleRollbackFailed) {
      keepForRecovery = true;
      writeFileSync(
        join(work, RECOVERY_MARKER),
        `${[error.message, ...error.errors.map(errorText)].join('\n')}\n`,
      );
    }
    throw error;
  } finally {
    if (!keepForRecovery) {
      try {
        if (existsSync(staged)) safeCall(ls.unregister, staged);
        const backup = `${staged}.prev`;
        if (existsSync(backup)) safeCall(ls.unregister, backup);
      } finally {
        rmSync(work, { recursive: true, force: true });
        removeIfEmpty(stagingRoot);
        if (stagingRoot !== fallbackRoot) {
          removeIfEmpty(dirname(stagingRoot));
        }
      }
    }
  }
}
