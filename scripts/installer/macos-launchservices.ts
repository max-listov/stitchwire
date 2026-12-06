import { constants as fsConstants } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { InstallerAbortError } from './cli.ts';
import { type MacosAppFsOps, MACOS_APP_NAME, tryLstat } from './macos-app.ts';
import { LSREGISTER_TIMEOUT_MS, type ProcessRunner, throwIfAborted } from './process.ts';

export const MACOS_APP_BUNDLE_ID = 'com.stitchwire.app';
export const LSREGISTER_PATH =
  '/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister';

export type InstallerAppStagingOptions = {
  home?: string;
  watchedDirs?: readonly string[];
  cachesDir?: string;
  deviceId?: (path: string) => number;
};

function canonicalFsPath(
  fsOps: Pick<MacosAppFsOps, 'lstatSync'> & Partial<Pick<MacosAppFsOps, 'realpathSync'>>,
  targetPath: string,
): string {
  const resolved = resolve(targetPath);
  if (fsOps.realpathSync === undefined || tryLstat(fsOps, resolved) === null) return resolved;
  try {
    return fsOps.realpathSync(resolved);
  } catch {
    return resolved;
  }
}

function existingAncestorFs(fsOps: Pick<MacosAppFsOps, 'lstatSync'>, targetPath: string): string {
  let current = resolve(targetPath);
  while (tryLstat(fsOps, current) === null) {
    const parent = dirname(current);
    if (parent === current) break;
    current = parent;
  }
  return current;
}

/**
 * Chooses a same-volume staging/backup root outside LaunchServices-watched `$HOME/Applications`
 * and `/Applications` (`$HOME/Library/Caches/com.stitchwire.app/install.noindex`) without creating
 * any directory before confirming matching `st_dev`. Falls back to `appDir` otherwise.
 */
export function resolveInstallerAppStagingRoot(
  appDir: string,
  fsOps: Pick<MacosAppFsOps, 'lstatSync' | 'statSync' | 'realpathSync'>,
  options: InstallerAppStagingOptions = {},
): string {
  const home = options.home ?? '';
  const watchedRaw =
    options.watchedDirs ??
    (home.length > 0 ? [join(home, 'Applications'), '/Applications'] : ['/Applications']);
  const watched = watchedRaw.map((dir) => canonicalFsPath(fsOps, dir));
  const normalizedAppDir = canonicalFsPath(fsOps, appDir);
  const isWatched = watched.some(
    (dir) => normalizedAppDir === dir || normalizedAppDir.startsWith(dir.endsWith('/') ? dir : `${dir}/`),
  );
  if (!isWatched) return appDir;

  const cachesDir = options.cachesDir ?? (home.length > 0 ? join(home, 'Library', 'Caches') : '');
  if (cachesDir.length === 0) return appDir;
  const preferred = join(cachesDir, MACOS_APP_BUNDLE_ID, 'install.noindex');
  const deviceId = options.deviceId ?? ((targetPath: string) => fsOps.statSync(targetPath).dev);
  try {
    if (deviceId(existingAncestorFs(fsOps, preferred)) === deviceId(existingAncestorFs(fsOps, appDir))) {
      return preferred;
    }
  } catch {
    return appDir;
  }
  return appDir;
}

function resolveLaunchServicesTarget(
  appPath: string,
  fsOps: Partial<Pick<MacosAppFsOps, 'lstatSync' | 'realpathSync'>>,
): string {
  if (fsOps.realpathSync === undefined) return appPath;
  if (
    fsOps.lstatSync !== undefined &&
    tryLstat(fsOps as Pick<MacosAppFsOps, 'lstatSync'>, appPath) === null
  ) {
    return appPath;
  }
  try {
    return fsOps.realpathSync(appPath);
  } catch {
    return appPath;
  }
}

async function runLaunchServicesFlag(params: {
  flag: '-f' | '-u';
  appPath: string;
  runner: ProcessRunner;
  fsOps: Pick<MacosAppFsOps, 'accessSync'> & Partial<Pick<MacosAppFsOps, 'lstatSync' | 'realpathSync'>>;
  signal?: AbortSignal;
  bestEffort?: boolean;
}): Promise<void> {
  const { flag, appPath, runner, fsOps, signal, bestEffort = false } = params;
  if (!bestEffort) throwIfAborted(signal);
  try {
    fsOps.accessSync(LSREGISTER_PATH, fsConstants.X_OK);
  } catch {
    return;
  }
  const target = resolveLaunchServicesTarget(appPath, fsOps);
  try {
    const res = await runner([LSREGISTER_PATH, flag, target], {
      timeoutMs: LSREGISTER_TIMEOUT_MS,
      signal: bestEffort ? undefined : signal,
    });
    if (!bestEffort && (res.aborted || signal?.aborted)) {
      throw new InstallerAbortError('lsregister interrupted');
    }
  } catch (err) {
    if (!bestEffort && (err instanceof InstallerAbortError || signal?.aborted)) throw err;
    // Best-effort LaunchServices call: never fail install, rollback, or cleanup.
  }
}

/** Best-effort LaunchServices unregister (`lsregister -u`) for a bundle path; propagates aborts unless `bestEffort`. */
export async function unregisterLaunchServicesPath(params: {
  appPath: string;
  runner: ProcessRunner;
  fsOps: Pick<MacosAppFsOps, 'accessSync'> & Partial<Pick<MacosAppFsOps, 'lstatSync' | 'realpathSync'>>;
  signal?: AbortSignal;
  bestEffort?: boolean;
}): Promise<void> {
  await runLaunchServicesFlag({ ...params, flag: '-u' });
}

/** Best-effort LaunchServices register (`lsregister -f`) for a bundle path; propagates aborts unless `bestEffort`. */
export async function registerLaunchServicesPath(params: {
  appPath: string;
  runner: ProcessRunner;
  fsOps: Pick<MacosAppFsOps, 'accessSync'> & Partial<Pick<MacosAppFsOps, 'lstatSync' | 'realpathSync'>>;
  signal?: AbortSignal;
  bestEffort?: boolean;
}): Promise<void> {
  await runLaunchServicesFlag({ ...params, flag: '-f' });
}

/** Best-effort post-commit LaunchServices refresh; propagates abort signals and ignores non-abort errors. */
export async function registerLaunchServices(params: {
  appDir: string;
  appDest: string;
  existingAppName: string | null;
  runner: ProcessRunner;
  fsOps: Pick<MacosAppFsOps, 'accessSync'> & Partial<Pick<MacosAppFsOps, 'lstatSync' | 'realpathSync'>>;
  signal?: AbortSignal;
}): Promise<void> {
  const { appDir, appDest, existingAppName, runner, fsOps, signal } = params;
  throwIfAborted(signal);
  if (existingAppName !== null && existingAppName !== MACOS_APP_NAME) {
    await unregisterLaunchServicesPath({
      appPath: join(appDir, existingAppName),
      runner,
      fsOps,
      signal,
    });
  }
  await registerLaunchServicesPath({ appPath: appDest, runner, fsOps, signal });
}
