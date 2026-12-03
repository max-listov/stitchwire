import { createHash, randomBytes } from 'node:crypto';
import * as nodeFs from 'node:fs';
import { dirname } from 'node:path';
import { InstallerError } from './cli.ts';
import {
  checkAncestorDirs,
  errnoCode,
  findAppEntry,
  MACOS_APP_NAME,
  tryLstat,
  tryStat,
} from './macos-app.ts';

const fsConstants = nodeFs.constants;

export type FsOps = Pick<
  typeof nodeFs,
  | 'lstatSync'
  | 'statSync'
  | 'fstatSync'
  | 'openSync'
  | 'readSync'
  | 'writeSync'
  | 'fchmodSync'
  | 'fsyncSync'
  | 'closeSync'
  | 'mkdirSync'
  | 'mkdtempSync'
  | 'readdirSync'
  | 'readlinkSync'
  | 'symlinkSync'
  | 'linkSync'
  | 'renameSync'
  | 'rmSync'
  | 'accessSync'
>;

export const defaultFsOps: FsOps = {
  lstatSync: nodeFs.lstatSync,
  statSync: nodeFs.statSync,
  fstatSync: nodeFs.fstatSync,
  openSync: nodeFs.openSync,
  readSync: nodeFs.readSync,
  writeSync: nodeFs.writeSync,
  fchmodSync: nodeFs.fchmodSync,
  fsyncSync: nodeFs.fsyncSync,
  closeSync: nodeFs.closeSync,
  mkdirSync: nodeFs.mkdirSync,
  mkdtempSync: nodeFs.mkdtempSync,
  readdirSync: nodeFs.readdirSync,
  readlinkSync: nodeFs.readlinkSync,
  symlinkSync: nodeFs.symlinkSync,
  linkSync: nodeFs.linkSync,
  renameSync: nodeFs.renameSync,
  rmSync: nodeFs.rmSync,
  accessSync: nodeFs.accessSync,
};

export type InstallTarget = {
  remote: string;
  staged: string;
  dest: string;
  mode: number;
  executable: boolean;
  wantSha: string;
};

export type TargetPaths = {
  dest: string;
  installPath: string;
  prevPath: string;
};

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

function tryRemoveAndConfirmGone(fsOps: FsOps, path: string, recursive: boolean): boolean {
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
  appStageDir: string | null = null;
  appPrev: string | null = null;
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
      writeErr(
        'stitchwire-install: error: interrupted while replacing files; the previous installation was put back',
      );
      return;
    }
    writeErr(
      'stitchwire-install: error: interrupted while replacing files; rollback did not complete and the installation may be incomplete',
    );
    for (const target of this.failedTargets) {
      writeErr(`stitchwire-install: error: rollback failed for target: ${target}`);
    }
    for (const backup of this.keptBackups) {
      writeErr(`stitchwire-install: error: backup preserved for manual recovery: ${backup}`);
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

    if (!appDestClear || this.appPrev === null || appTarget === null || this.appDest === null) {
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
      if (!this.keptBackups.has(target.prevPath)) tryRemove(this.fsOps, target.prevPath, false);
    }
    if (this.appStageDir !== null) tryRemove(this.fsOps, this.appStageDir, true);
    if (this.appPrev !== null && !this.keptBackups.has(this.appPrev)) {
      tryRemove(this.fsOps, this.appPrev, true);
    }
    if (this.tmpDir !== null) tryRemove(this.fsOps, this.tmpDir, true);
  }
}

function formatOctalMode(mode: number): string {
  return (mode & 0o7777).toString(8).padStart(4, '0');
}

function hashOpenFd(fd: number, fsOps: FsOps): string {
  const hash = createHash('sha256');
  const buf = Buffer.allocUnsafe(64 * 1024);
  while (true) {
    const n = fsOps.readSync(fd, buf, 0, buf.length, null);
    if (n === 0) break;
    hash.update(buf.subarray(0, n));
  }
  return hash.digest('hex');
}

function copyOpenFdExclusive(inFd: number, dstPath: string, mode: number, fsOps: FsOps): void {
  let outFd: number | null = null;
  let created = false;
  try {
    outFd = fsOps.openSync(
      dstPath,
      fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL | fsConstants.O_NOFOLLOW,
      0o600,
    );
    created = true;
    const buf = Buffer.allocUnsafe(64 * 1024);
    while (true) {
      const n = fsOps.readSync(inFd, buf, 0, buf.length, null);
      if (n === 0) break;
      let written = 0;
      while (written < n) written += fsOps.writeSync(outFd, buf, written, n - written);
    }
    // Apply exact target permissions on the descriptor so restrictive umasks (e.g. 0077) cannot strip bits.
    fsOps.fchmodSync(outFd, mode);
    fsOps.fsyncSync(outFd);
  } catch (err) {
    if (outFd !== null) {
      try {
        fsOps.closeSync(outFd);
      } catch {
        // Close descriptor before unlinking failed copy.
      }
      outFd = null;
    }
    // Only remove `dstPath` if `openSync(..., O_EXCL | O_NOFOLLOW)` actually created it; never delete
    // a pre-existing file or symlink when `openSync` failed with EEXIST/ELOOP.
    if (created) {
      tryRemove(fsOps, dstPath, false);
    }
    throw err;
  } finally {
    if (outFd !== null) fsOps.closeSync(outFd);
  }
}

export function writeExclusiveCopy(srcPath: string, dstPath: string, mode: number, fsOps: FsOps): void {
  const inFd = fsOps.openSync(srcPath, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  try {
    copyOpenFdExclusive(inFd, dstPath, mode, fsOps);
  } finally {
    fsOps.closeSync(inFd);
  }
}

export function backupExistingDestination(dest: string, prevPath: string, fsOps: FsOps): boolean {
  const info = tryLstat(fsOps, dest);
  if (info === null) return false;
  if (info.isSymbolicLink()) {
    fsOps.symlinkSync(fsOps.readlinkSync(dest), prevPath);
    return true;
  }
  if (!info.isFile()) return false;

  let inFd: number;
  try {
    inFd = fsOps.openSync(dest, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  } catch (err) {
    const code = errnoCode(err);
    if (code === 'ENOENT') return false;
    if (code === 'EACCES') {
      // Unreadable file (e.g. mode 0000): preserve via hard link; fail closed if hard-linking also
      // fails so Phase 2 never overwrites an existing file without a recoverable backup.
      try {
        fsOps.linkSync(dest, prevPath);
        return true;
      } catch (linkErr) {
        throw new InstallerError(`cannot back up unreadable destination ${dest}`, { cause: linkErr });
      }
    }
    throw err;
  }

  try {
    copyOpenFdExclusive(inFd, prevPath, fsOps.fstatSync(inFd).mode & 0o7777, fsOps);
    return true;
  } finally {
    fsOps.closeSync(inFd);
  }
}

export function inspectRegularFile(path: string, fsOps: FsOps): { mode: number; sha256: string } | null {
  const info = tryLstat(fsOps, path);
  if (info === null || !info.isFile()) return null;
  let fd: number;
  try {
    fd = fsOps.openSync(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  } catch (err) {
    const code = errnoCode(err);
    if (code === 'ENOENT' || code === 'EACCES' || code === 'ELOOP' || code === 'ENOTDIR') return null;
    throw err;
  }
  try {
    const finfo = fsOps.fstatSync(fd);
    if (!finfo.isFile()) return null;
    return { mode: finfo.mode & 0o7777, sha256: hashOpenFd(fd, fsOps) };
  } finally {
    fsOps.closeSync(fd);
  }
}

export function checkDestSlots(dests: readonly string[], fsOps: FsOps): void {
  for (const dest of dests) {
    checkAncestorDirs(dest, fsOps);
    const info = tryLstat(fsOps, dest);
    if (info === null) continue;
    if (info.isDirectory()) {
      throw new InstallerError(`destination ${dest} is a directory; refusing to overwrite`);
    }
    if (info.isSymbolicLink()) {
      if (tryStat(fsOps, dest)?.isDirectory() === true) {
        throw new InstallerError(`destination ${dest} is a directory; refusing to overwrite`);
      }
    } else if (!info.isFile()) {
      throw new InstallerError(`destination ${dest} is not a regular file; refusing to overwrite`);
    }
  }
}

export function verifyInstalledFiles(targets: readonly InstallTarget[], fsOps: FsOps): void {
  for (const target of targets) {
    const info = tryLstat(fsOps, target.dest);
    if (info === null || !info.isFile()) {
      throw new InstallerError(`installed file ${target.dest} is missing or not a regular file`);
    }
    const gotMode = info.mode & 0o7777;
    if (gotMode !== target.mode) {
      throw new InstallerError(
        `installed file ${target.dest} has mode ${formatOctalMode(gotMode)}, expected ${formatOctalMode(target.mode)}`,
      );
    }
    try {
      fsOps.accessSync(
        target.dest,
        target.executable ? fsConstants.R_OK | fsConstants.X_OK : fsConstants.R_OK,
      );
    } catch (cause) {
      throw new InstallerError(
        target.executable
          ? `installed runtime ${target.dest} is not readable and executable`
          : `installed file ${target.dest} is not readable`,
        { cause },
      );
    }

    let fd: number;
    try {
      fd = fsOps.openSync(target.dest, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
    } catch (cause) {
      throw new InstallerError(`installed file ${target.dest} is missing or not a regular file`, { cause });
    }
    let gotSha: string;
    try {
      const finfo = fsOps.fstatSync(fd);
      if (!finfo.isFile()) {
        throw new InstallerError(`installed file ${target.dest} is missing or not a regular file`);
      }
      const fdMode = finfo.mode & 0o7777;
      if (fdMode !== target.mode) {
        throw new InstallerError(
          `installed file ${target.dest} has mode ${formatOctalMode(fdMode)}, expected ${formatOctalMode(target.mode)}`,
        );
      }
      gotSha = hashOpenFd(fd, fsOps);
    } finally {
      fsOps.closeSync(fd);
    }

    if (gotSha !== target.wantSha) {
      throw new InstallerError(
        `installed file ${target.dest} checksum mismatch (expected ${target.wantSha}, got ${gotSha})`,
      );
    }
  }
}
