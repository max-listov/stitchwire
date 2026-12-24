import { randomBytes } from 'node:crypto';
import { tryLstat } from './files.ts';
import { defaultFsOps, type FsOps, type TargetPaths } from './install.ts';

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
 * Tracks Phase 2 replacement state so any failure or signal rolls back replaced files atomically,
 * preserves backups whenever restoration fails, and cleans staging.
 */
export class InstallTransaction {
  readonly suffix: string;
  tmpDir: string | null = null;
  targets: TargetPaths[] = [];
  /** True while installed files are between previous and next states; cleared only by `commit()`. */
  replacing = false;
  /** Target indices whose swap has started (`push` before `renameSync`). */
  replacedIndices: number[] = [];

  /** True if any rollback step failed or could not inspect destination state. */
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
  }

  private cleanupStagingSync(): void {
    for (const target of this.targets) {
      tryRemove(this.fsOps, target.installPath, false);
      if (!this.keptBackups.has(target.prevPath))
        tryRemove(this.fsOps, target.prevPath, false);
    }
    if (this.tmpDir !== null) tryRemove(this.fsOps, this.tmpDir, true);
  }
}
