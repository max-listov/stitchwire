import { dirname, join } from 'node:path';
import { MACOS_APP_NAME, tryLstat, tryStat } from './app-files.ts';
import { InstallerError } from './cli.ts';
import {
  backupExistingDestination,
  checkDestSlots,
  type FsOps,
  type InstallTarget,
  verifyInstalledFiles,
  writeExclusiveCopy,
} from './install.ts';
import {
  checkAppSlot,
  copyAppBesideDestination,
  findAppEntry,
  type StagedMacosApp,
  verifyCodesign,
} from './macos-app.ts';
import {
  type InstallerAppStagingOptions,
  resolveInstallerAppStagingRoot,
  unregisterLaunchServicesPath,
} from './macos-launchservices.ts';
import { type ProcessRunner, throwIfAborted } from './process.ts';
import type { InstallTransaction } from './transaction.ts';

/**
 * Executes Phase 2 atomic replacement of changed binaries, macOS sidecar and `StitchWire.app`,
 * unregistering any pre-existing bundle prior to swap and any displaced backup prior to removal.
 */
export async function performPhase2Swap(params: {
  targets: readonly InstallTarget[];
  pendingIndices: readonly number[];
  destPaths: readonly string[];
  stagedAppState: StagedMacosApp | null;
  withMacosApp: boolean;
  appDir: string;
  home: string;
  skipLaunchServices: boolean;
  appStaging?: InstallerAppStagingOptions;
  tx: InstallTransaction;
  fsOps: FsOps;
  runner: ProcessRunner;
  /** Proves the replaced files in use; a failure puts the previous ones back. */
  confirm: () => Promise<void>;
  signal?: AbortSignal;
}): Promise<void> {
  const {
    targets,
    pendingIndices,
    destPaths,
    stagedAppState,
    withMacosApp,
    appDir,
    home,
    skipLaunchServices,
    appStaging,
    tx,
    fsOps,
    runner,
    confirm,
    signal,
  } = params;
  const appPending = stagedAppState?.pending === true;

  checkDestSlots(destPaths, fsOps);
  if (withMacosApp) checkAppSlot(appDir, fsOps);

  for (const index of pendingIndices) {
    const target = targets[index];
    const paths = tx.targets[index];
    if (target === undefined || paths === undefined) continue;
    fsOps.mkdirSync(dirname(target.dest), { recursive: true });
    writeExclusiveCopy(target.staged, paths.installPath, target.mode, fsOps);
    backupExistingDestination(target.dest, paths.prevPath, fsOps);
  }

  if (appPending && stagedAppState !== null) {
    const appStagingRoot = resolveInstallerAppStagingRoot(appDir, fsOps, {
      home,
      ...appStaging,
    });
    tx.appStagingRoot = appStagingRoot !== appDir ? appStagingRoot : null;
    tx.appStageDir = await copyAppBesideDestination({
      stagedApp: stagedAppState.stagedApp,
      appDir,
      stagingRoot: appStagingRoot,
      suffix: tx.suffix,
      runner,
      fsOps,
      signal,
      skipLaunchServices,
      onStageDirCreated(stageDir) {
        tx.appStageDir = stageDir;
      },
    });
    if (
      stagedAppState.appOrigPath !== null &&
      tryLstat(fsOps, stagedAppState.appOrigPath)?.isDirectory()
    ) {
      tx.appPrev = join(appStagingRoot, `${MACOS_APP_NAME}.prev.${tx.suffix}.noindex`);
    }
  }

  checkDestSlots(destPaths, fsOps);
  if (withMacosApp) checkAppSlot(appDir, fsOps);
  throwIfAborted(signal);

  if (
    appPending &&
    !skipLaunchServices &&
    stagedAppState !== null &&
    stagedAppState.appOrigPath !== null &&
    tryLstat(fsOps, stagedAppState.appOrigPath)?.isDirectory()
  ) {
    tx.appUnregisteredPath = stagedAppState.appOrigPath;
    await unregisterLaunchServicesPath({
      appPath: stagedAppState.appOrigPath,
      runner,
      fsOps,
      signal,
    });
  }

  tx.replacing = true;
  for (const index of pendingIndices) {
    const target = targets[index];
    const paths = tx.targets[index];
    if (target === undefined || paths === undefined) continue;
    const destInfo = tryLstat(fsOps, target.dest);
    if (
      destInfo !== null &&
      (destInfo.isDirectory() ||
        (destInfo.isSymbolicLink() &&
          tryStat(fsOps, target.dest)?.isDirectory() === true))
    ) {
      throw new InstallerError(
        `destination ${target.dest} is a directory; refusing to overwrite`,
      );
    }
    tx.replacedIndices.push(index);
    fsOps.renameSync(paths.installPath, target.dest);
  }

  if (appPending && stagedAppState !== null && tx.appStageDir !== null) {
    if (
      stagedAppState.appOrigPath !== null &&
      tx.appPrev !== null &&
      tryLstat(fsOps, stagedAppState.appOrigPath)?.isDirectory()
    ) {
      fsOps.renameSync(stagedAppState.appOrigPath, tx.appPrev);
      tx.appBackedUp = true;
    }
    throwIfAborted(signal);
    tx.appReplaced = true;
    fsOps.renameSync(join(tx.appStageDir, MACOS_APP_NAME), stagedAppState.appDest);
    const postSwapSigned = await verifyCodesign(stagedAppState.appDest, runner, signal);
    throwIfAborted(signal);
    if (!postSwapSigned) {
      throw new InstallerError(
        'installed StitchWire.app failed post-swap codesign verification',
      );
    }
    if (findAppEntry(appDir, MACOS_APP_NAME, fsOps) !== MACOS_APP_NAME) {
      throw new InstallerError('installed bundle directory casing is not StitchWire.app');
    }
  }

  verifyInstalledFiles(targets, fsOps);
  throwIfAborted(signal);
  await confirm();
  throwIfAborted(signal);
  if (
    appPending &&
    !skipLaunchServices &&
    tx.appPrev !== null &&
    tryLstat(fsOps, tx.appPrev)?.isDirectory()
  ) {
    await unregisterLaunchServicesPath({
      appPath: tx.appPrev,
      runner,
      fsOps,
      signal,
    });
  }
  tx.commit();
}
