import {
  type accessSync,
  constants as fsConstants,
  type lstatSync,
  type mkdirSync,
  type readdirSync,
  type realpathSync,
  type rmdirSync,
  type rmSync,
  type Stats,
  type statSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import { InstallerAbortError, InstallerError, type InstallerLogger, type SupportedArch } from './cli.ts';
import { unregisterLaunchServicesPath } from './macos-launchservices.ts';
import {
  CODESIGN_VERIFY_TIMEOUT_MS,
  DITTO_COPY_TIMEOUT_MS,
  PLUTIL_TIMEOUT_MS,
  type ProcessRunner,
  TAR_EXTRACT_TIMEOUT_MS,
  throwIfAborted,
} from './process.ts';
import { fetchToFile, type TransportOptions } from './transport.ts';

export const MACOS_APP_NAME = 'StitchWire.app';
const REQUIRED_MACOS_TOOLS = ['tar', 'codesign', 'plutil', 'ditto'] as const;

export type MacosAppFsOps = {
  lstatSync: typeof lstatSync;
  statSync: typeof statSync;
  mkdirSync: typeof mkdirSync;
  readdirSync: typeof readdirSync;
  realpathSync: typeof realpathSync;
  rmdirSync: typeof rmdirSync;
  rmSync: typeof rmSync;
  accessSync: typeof accessSync;
};

export type WhichFn = (command: string) => string | null;

export function errnoCode(err: unknown): string | undefined {
  if (typeof err === 'object' && err !== null && 'code' in err) {
    const code = (err as { code?: unknown }).code;
    return typeof code === 'string' ? code : undefined;
  }
  return undefined;
}

export function tryLstat(fsOps: Pick<MacosAppFsOps, 'lstatSync'>, path: string): Stats | null {
  try {
    return fsOps.lstatSync(path);
  } catch (err) {
    const code = errnoCode(err);
    if (code === 'ENOENT' || code === 'ENOTDIR') return null;
    throw err;
  }
}

export function tryStat(fsOps: Pick<MacosAppFsOps, 'statSync'>, path: string): Stats | null {
  try {
    return fsOps.statSync(path);
  } catch (err) {
    const code = errnoCode(err);
    if (code === 'ENOENT' || code === 'ENOTDIR') return null;
    throw err;
  }
}

export function checkAncestorDirs(
  targetPath: string,
  fsOps: Pick<MacosAppFsOps, 'lstatSync' | 'statSync'>,
): void {
  let current = dirname(targetPath);
  while (true) {
    const linfo = tryLstat(fsOps, current);
    if (linfo !== null) {
      if (linfo.isDirectory()) return;
      if (linfo.isSymbolicLink()) {
        if (tryStat(fsOps, current)?.isDirectory()) return;
      }
      throw new InstallerError(`destination parent ${current} is not a directory`);
    }
    const next = dirname(current);
    if (next === current) return;
    current = next;
  }
}

/** Verifies required macOS bundle tools exist on PATH before downloading any release assets. */
export function checkMacosAppTools(which: WhichFn = (cmd) => Bun.which(cmd)): void {
  for (const tool of REQUIRED_MACOS_TOOLS) {
    if (which(tool) === null) {
      throw new InstallerError(`${tool} is required for --with-macos-app`);
    }
  }
}

/** Returns the exact on-disk entry in `appDir` matching `expectedName` case-insensitively, or null. */
export function findAppEntry(
  appDir: string,
  expectedName: string,
  fsOps: Pick<MacosAppFsOps, 'readdirSync'>,
): string | null {
  let entries: string[];
  try {
    entries = fsOps.readdirSync(appDir);
  } catch (err) {
    const code = errnoCode(err);
    if (code === 'ENOENT' || code === 'ENOTDIR') return null;
    throw err;
  }
  const expectedLower = expectedName.toLowerCase();
  for (const entry of entries) {
    if (entry.toLowerCase() === expectedLower) {
      return entry;
    }
  }
  return null;
}

/** Refuses non-directory app parent paths and non-directory pre-existing StitchWire.app entries. */
export function checkAppSlot(appDir: string, fsOps: MacosAppFsOps): void {
  checkAncestorDirs(join(appDir, MACOS_APP_NAME), fsOps);
  const existingName = findAppEntry(appDir, MACOS_APP_NAME, fsOps);
  if (existingName !== null) {
    const existingPath = join(appDir, existingName);
    const info = tryLstat(fsOps, existingPath);
    if (info !== null && !info.isDirectory()) {
      throw new InstallerError(`destination ${existingPath} is not a directory; refusing to overwrite`);
    }
  }
}

export async function verifyCodesign(
  appPath: string,
  runner: ProcessRunner,
  signal?: AbortSignal,
): Promise<boolean> {
  throwIfAborted(signal);
  const result = await runner(['codesign', '--verify', '--deep', '--strict', appPath], {
    timeoutMs: CODESIGN_VERIFY_TIMEOUT_MS,
    signal,
  });
  if (result.aborted || signal?.aborted) {
    throw new InstallerAbortError('codesign verification interrupted');
  }
  return result.exitCode === 0 && !result.timedOut;
}

export async function bundleFingerprint(
  appPath: string,
  runner: ProcessRunner,
  fsOps: Pick<MacosAppFsOps, 'lstatSync'>,
  signal?: AbortSignal,
): Promise<string | null> {
  const plistPath = join(appPath, 'Contents', 'Info.plist');
  const info = tryLstat(fsOps, plistPath);
  if (info === null || !info.isFile()) return null;
  const result = await runner(
    ['plutil', '-extract', 'StitchWireBuildFingerprint', 'raw', '-o', '-', plistPath],
    { timeoutMs: PLUTIL_TIMEOUT_MS, signal },
  );
  if (result.aborted || signal?.aborted) {
    throw new InstallerAbortError('plutil interrupted');
  }
  if (result.exitCode !== 0 || result.timedOut) return null;
  const trimmed = result.stdout.trim();
  return trimmed.length > 0 ? trimmed : null;
}

export type StagedMacosApp = {
  pending: boolean;
  appDest: string;
  appOrigPath: string | null;
  existingAppName: string | null;
  stagedApp: string;
};

export async function stageMacosApp(params: {
  version: string;
  arch: SupportedArch;
  baseUrl: string;
  sums: ReadonlyMap<string, string>;
  tmpDir: string;
  appDir: string;
  logger: InstallerLogger;
  runner: ProcessRunner;
  fsOps: MacosAppFsOps;
  transport: TransportOptions;
}): Promise<StagedMacosApp> {
  const { version, arch, baseUrl, sums, tmpDir, appDir, logger, runner, fsOps, transport } = params;
  const archiveName = `stitchwire-app-${version}.darwin-${arch}.tar.gz`;
  const wantApp = sums.get(archiveName);
  if (wantApp === undefined) {
    throw new InstallerError(`SHA256SUMS does not list ${archiveName}`);
  }

  const appTar = join(tmpDir, archiveName);
  logger.say(`downloading ${archiveName}…`);
  const downloaded = await fetchToFile(`${baseUrl}/${archiveName}`, appTar, transport);
  if (downloaded.sha256 !== wantApp) {
    throw new InstallerError(
      `${archiveName} checksum mismatch (expected ${wantApp}, got ${downloaded.sha256}); existing installation untouched`,
    );
  }

  const appExtract = join(tmpDir, 'app-extract.noindex');
  fsOps.mkdirSync(appExtract, { recursive: true, mode: 0o700 });
  const extracted = await runner(['tar', '-xzf', appTar, '-C', appExtract], {
    timeoutMs: TAR_EXTRACT_TIMEOUT_MS,
    signal: transport.signal,
  });
  if (extracted.aborted || transport.signal?.aborted) {
    throw new InstallerAbortError('tar extraction interrupted');
  }
  if (extracted.exitCode !== 0 || extracted.timedOut) {
    throw new InstallerError(`cannot extract ${archiveName}`);
  }

  const stagedApp = join(appExtract, MACOS_APP_NAME);
  const stagedInfo = tryLstat(fsOps, stagedApp);
  if (stagedInfo === null || !stagedInfo.isDirectory()) {
    throw new InstallerError(`${archiveName} does not contain ${MACOS_APP_NAME}`);
  }

  const launcherPath = join(stagedApp, 'Contents', 'MacOS', 'stitchwire-launcher');
  const launcherInfo = tryLstat(fsOps, launcherPath);
  if (launcherInfo === null || !launcherInfo.isFile()) {
    throw new InstallerError('extracted StitchWire.app lacks executable stitchwire-launcher');
  }
  try {
    fsOps.accessSync(launcherPath, fsConstants.R_OK | fsConstants.X_OK);
  } catch (cause) {
    throw new InstallerError('extracted StitchWire.app lacks executable stitchwire-launcher', {
      cause,
    });
  }

  const stagedSigned = await verifyCodesign(stagedApp, runner, transport.signal);
  if (!stagedSigned) {
    throw new InstallerError('extracted StitchWire.app failed codesign verification');
  }

  const appDest = join(appDir, MACOS_APP_NAME);
  const existingAppName = findAppEntry(appDir, MACOS_APP_NAME, fsOps);
  const appOrigPath = existingAppName === null ? null : join(appDir, existingAppName);

  const wantFp = await bundleFingerprint(stagedApp, runner, fsOps, transport.signal);
  const gotFp =
    existingAppName === MACOS_APP_NAME
      ? await bundleFingerprint(appDest, runner, fsOps, transport.signal)
      : null;

  if (
    existingAppName === MACOS_APP_NAME &&
    wantFp !== null &&
    gotFp === wantFp &&
    (await verifyCodesign(appDest, runner, transport.signal))
  ) {
    logger.say(`${appDest}: already ${version} (unchanged)`);
    return { pending: false, appDest, appOrigPath, existingAppName, stagedApp };
  }

  return { pending: true, appDest, appOrigPath, existingAppName, stagedApp };
}

function tryRmdirEmpty(fsOps: Pick<MacosAppFsOps, 'rmdirSync'>, targetPath: string): void {
  try {
    fsOps.rmdirSync(targetPath);
  } catch {
    // Keep non-empty sibling staging directories untouched.
  }
}

/**
 * Copies the verified `.app` bundle onto the same volume as `$STITCHWIRE_APP_DIR` using `ditto`
 * (preserving code signatures, symlinks, and extended attributes) inside an exclusively created
 * `.noindex` directory (outside LS-watched Applications folders when `stagingRoot` differs from
 * `appDir`). Removes the newly created staging directory on failure without touching pre-existing
 * directories on `EEXIST`.
 */
export async function copyAppBesideDestination(params: {
  stagedApp: string;
  appDir: string;
  stagingRoot?: string;
  suffix: string;
  runner: ProcessRunner;
  fsOps: MacosAppFsOps;
  signal?: AbortSignal;
  skipLaunchServices?: boolean;
  onStageDirCreated?: (stageDir: string) => void;
}): Promise<string> {
  const {
    stagedApp,
    appDir,
    stagingRoot,
    suffix,
    runner,
    fsOps,
    signal,
    skipLaunchServices = false,
    onStageDirCreated,
  } = params;
  fsOps.mkdirSync(appDir, { recursive: true });
  const stageParent = stagingRoot ?? appDir;
  if (stageParent !== appDir) {
    fsOps.mkdirSync(stageParent, { recursive: true, mode: 0o700 });
  }
  const appStageDir = join(stageParent, `${MACOS_APP_NAME}.install.${suffix}.noindex`);
  // Exclusive creation: if `EEXIST` throws here, no cleanup runs so an existing directory is never touched.
  fsOps.mkdirSync(appStageDir, { mode: 0o700 });
  onStageDirCreated?.(appStageDir);

  const stagedCopy = join(appStageDir, MACOS_APP_NAME);
  try {
    const copied = await runner(['ditto', stagedApp, stagedCopy], {
      timeoutMs: DITTO_COPY_TIMEOUT_MS,
      signal,
    });
    if (copied.aborted || signal?.aborted) {
      throw new InstallerAbortError('ditto staging interrupted');
    }
    if (copied.exitCode !== 0 || copied.timedOut) {
      throw new InstallerError('cannot stage StitchWire.app');
    }

    const verified = await verifyCodesign(stagedCopy, runner, signal);
    if (!verified) {
      throw new InstallerError('staged StitchWire.app failed codesign verification');
    }
    return appStageDir;
  } catch (err) {
    if (!skipLaunchServices && tryLstat(fsOps, stagedCopy) !== null) {
      await unregisterLaunchServicesPath({
        appPath: stagedCopy,
        runner,
        fsOps,
        bestEffort: true,
      });
    }
    try {
      fsOps.rmSync(appStageDir, { recursive: true, force: true });
    } catch {
      // Best-effort cleanup of the staging directory created above.
    }
    if (stageParent !== appDir) {
      tryRmdirEmpty(fsOps, stageParent);
      tryRmdirEmpty(fsOps, dirname(stageParent));
    }
    throw err;
  }
}
