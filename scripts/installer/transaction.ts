import { randomBytes } from 'node:crypto';
import { dirname } from 'node:path';
import { MACOS_APP_NAME, tryLstat } from './app-files.ts';
import { defaultFsOps, type FsOps, type TargetPaths } from './install.ts';
import { findAppEntry } from './macos-app.ts';

function tryRemoveDirIfEmpty(fsOps: Pick<FsOps, 'rmdirSync'>, path: string): void {
  try {
    fsOps.rmdirSync(path);
  } catch {
    // Keep non-empty sibling staging directories or missing directories untouched.
  }
}

function tryRemove(fsOps: FsOps, path: string, recursive: boolean): void {
  try {
    fsOps.rmSync(path, recursive ? { recursive: true, force: true } : { force: true });
  } catch {
    // Best-effort staging/backup cleanup; never masks the primary error or rollback report.
  }
}

function tryMoveAndConfirmGone(fsOps: FsOps, src: string, dst: string): boolean {
  try {
    fsOps.renameSync(src, dst);
    return tryLstat(fsOps, src) === null;
  } catch {
    return false;
  }
}

function tryRemoveAndConfirmGone(
  fsOps: FsOps,
  path: string,
  recursive: boolean,
): boolean {
  try {
    fsOps.rmSync(path, recursive ? { recursive: true, force: true } : { force: true });
    return tryLstat(fsOps, path) === null;
  } catch {
    return false;
  }
}

/**
 * Tracks Phase 2 replacement state so any failure or signal rolls back replaced files and macOS
 * `.app` bundles atomically, preserves backups whenever restoration fails, and cleans staging.
 */
export class InstallTransaction {
  readonly suffix: string;
  tmpDir: string | null = null;
  targets: TargetPaths[] = [];
  /** True while installed files are between previous and next states; cleared only by `commit()`. */
  replacing = false;
  /** Target indices whose swap has started (`push` before `renameSync`). */
  replacedIndices: number[] = [];
  appDest: string | null = null;
  appOrigPath: string | null = null;
  /** Non-null when staging/backup live in a cache root outside `appDir`, so empty cache dirs are pruned on cleanup. */
  appStagingRoot: string | null = null;
  appStageDir: string | null = null;
  appPrev: string | null = null;
  /** Original installed bundle path unregistered before Phase 2 swap so rollback can best-effort re-register it. */
  appUnregisteredPath: string | null = null;
  /** True once `appOrigPath` has been moved to `appPrev`, before `appReplaced` becomes true. */
  appBackedUp = false;
  /** True once Phase 2 begins moving the staged `.app` bundle into `appDest`. */
  appReplaced = false;

  /** True if any file or `.app` rollback step failed or could not inspect destination state. */
  rollbackFailed = false;
  readonly failedTargets: string[] = [];
  readonly keptBackups = new Set<string>();

  /** Ensures `commit()` and `rollbackAndCleanupSync()` run at most once per transaction. */
  private finalized = false;
  /** Re-entrancy guard preventing nested rollback invocation if a signal fires mid-rollback. */
  private rollingBack = false;
  private readonly fsOps: FsOps;

  constructor(fsOps: FsOps = defaultFsOps, suffix = randomBytes(8).toString('hex')) {
    this.fsOps = fsOps;
    this.suffix = suffix;
  }

  private recordFailedTarget(path: string): void {
    if (!this.failedTargets.includes(path)) this.failedTargets.push(path);
  }

  commit(): void {
    if (this.finalized) return;
    this.replacing = false;
    this.appUnregisteredPath = null;
    this.cleanupStagingSync();
    this.finalized = true;
  }

  rollbackAndCleanupSync(writeErr: (line: string) => void): void {
    if (this.finalized || this.rollingBack) return;
    this.rollingBack = true;
    const wasReplacing = this.replacing;
    try {
      if (wasReplacing) this.restorePreviousSync();
      this.cleanupStagingSync();
      if (wasReplacing) this.emitRollbackReport(writeErr);
    } finally {
      this.replacing = false;
      this.rollingBack = false;
      this.finalized = true;
    }
  }

  private emitRollbackReport(writeErr: (line: string) => void): void {
    if (!this.rollbackFailed) {
      writeErr('stitchwire-install: the previous installation was put back');
      return;
    }
    writeErr(
      'stitchwire-install: error: stopped while replacing files; rollback did not complete and the installation may be incomplete',
    );
    for (const target of this.failedTargets) {
      writeErr(`stitchwire-install: error: rollback failed for target: ${target}`);
    }
    for (const backup of this.keptBackups) {
      writeErr(
        `stitchwire-install: error: backup preserved for manual recovery: ${backup}`,
      );
    }
  }

  private restorePreviousSync(): void {
    for (const index of this.replacedIndices) {
      const target = this.targets[index];
      if (target === undefined) continue;
      try {
        const prevInfo = tryLstat(this.fsOps, target.prevPath);
        if (prevInfo !== null && (prevInfo.isFile() || prevInfo.isSymbolicLink())) {
          if (!tryMoveAndConfirmGone(this.fsOps, target.prevPath, target.dest)) {
            this.rollbackFailed = true;
            this.recordFailedTarget(target.dest);
            this.keptBackups.add(target.prevPath);
          }
        } else if (tryLstat(this.fsOps, target.dest) !== null) {
          if (!tryRemoveAndConfirmGone(this.fsOps, target.dest, false)) {
            this.rollbackFailed = true;
            this.recordFailedTarget(target.dest);
          }
        }
      } catch {
        // Unexpected OS error (e.g. EACCES/EIO) inspecting target or backup: record failure, keep
        // any backup path conservatively, and continue restoring remaining targets.
        this.rollbackFailed = true;
        this.recordFailedTarget(target.dest);
        this.keptBackups.add(target.prevPath);
      }
    }

    // Enter .app rollback if the swap started, backup completed, or `appPrev` exists/cannot be inspected
    // (closing the window right after moving `appOrigPath -> appPrev` before `appBackedUp = true`).
    let appPrevTriggered = false;
    if (this.appPrev !== null) {
      try {
        appPrevTriggered = tryLstat(this.fsOps, this.appPrev)?.isDirectory() === true;
      } catch {
        appPrevTriggered = true;
      }
    }
    if (this.appReplaced || this.appBackedUp || appPrevTriggered) {
      this.restoreAppSync();
    }
  }

  private restoreAppSync(): void {
    const appTarget = this.appOrigPath ?? this.appDest;
    let appDestClear = true;
    if (this.appReplaced && this.appDest !== null) {
      let destFailed = false;
      try {
        if (tryLstat(this.fsOps, this.appDest) !== null) {
          destFailed = !tryRemoveAndConfirmGone(this.fsOps, this.appDest, true);
        }
      } catch {
        destFailed = true;
      }
      if (destFailed) {
        this.rollbackFailed = true;
        appDestClear = false;
        this.recordFailedTarget(this.appDest);
        if (this.appPrev !== null) {
          let keepPrev = true;
          try {
            keepPrev = tryLstat(this.fsOps, this.appPrev)?.isDirectory() === true;
          } catch {
            keepPrev = true;
          }
          if (keepPrev) this.keptBackups.add(this.appPrev);
        }
      }
    }

    if (
      !appDestClear ||
      this.appPrev === null ||
      appTarget === null ||
      this.appDest === null
    ) {
      return;
    }

    let prevIsDir = false;
    try {
      prevIsDir = tryLstat(this.fsOps, this.appPrev)?.isDirectory() === true;
    } catch {
      this.rollbackFailed = true;
      this.recordFailedTarget(appTarget);
      this.keptBackups.add(this.appPrev);
      return;
    }
    if (!prevIsDir) return;

    // On case-insensitive APFS, renaming a backup bundle onto an existing directory (even with
    // different casing) nests the backup inside it; treat unreadable appDir fail-closed as occupied.
    let destOccupied = true;
    try {
      destOccupied =
        tryLstat(this.fsOps, this.appDest) !== null ||
        tryLstat(this.fsOps, appTarget) !== null ||
        findAppEntry(dirname(this.appDest), MACOS_APP_NAME, this.fsOps) !== null;
    } catch {
      destOccupied = true;
    }
    if (destOccupied || !tryMoveAndConfirmGone(this.fsOps, this.appPrev, appTarget)) {
      this.rollbackFailed = true;
      this.recordFailedTarget(appTarget);
      this.keptBackups.add(this.appPrev);
    }
  }

  private cleanupStagingSync(): void {
    for (const target of this.targets) {
      tryRemove(this.fsOps, target.installPath, false);
      if (!this.keptBackups.has(target.prevPath))
        tryRemove(this.fsOps, target.prevPath, false);
    }
    if (this.appStageDir !== null) tryRemove(this.fsOps, this.appStageDir, true);
    if (this.appPrev !== null && !this.keptBackups.has(this.appPrev)) {
      tryRemove(this.fsOps, this.appPrev, true);
    }
    if (this.appStagingRoot !== null) {
      tryRemoveDirIfEmpty(this.fsOps, this.appStagingRoot);
      tryRemoveDirIfEmpty(this.fsOps, dirname(this.appStagingRoot));
    }
    if (this.tmpDir !== null) tryRemove(this.fsOps, this.tmpDir, true);
  }
}
