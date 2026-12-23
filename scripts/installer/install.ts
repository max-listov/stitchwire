import { createHash } from 'node:crypto';
import nodeFs from 'node:fs';
import { errnoCode, tryLstat, tryStat } from './app-files.ts';
import { InstallerError } from './cli.ts';
import { checkAncestorDirs } from './macos-app.ts';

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
  | 'realpathSync'
  | 'symlinkSync'
  | 'linkSync'
  | 'renameSync'
  | 'rmdirSync'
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
  realpathSync: nodeFs.realpathSync,
  symlinkSync: nodeFs.symlinkSync,
  linkSync: nodeFs.linkSync,
  renameSync: nodeFs.renameSync,
  rmdirSync: nodeFs.rmdirSync,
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

function copyOpenFdExclusive(
  inFd: number,
  dstPath: string,
  mode: number,
  fsOps: FsOps,
): void {
  let outFd: number | null = null;
  let created = false;
  try {
    outFd = fsOps.openSync(
      dstPath,
      fsConstants.O_WRONLY |
        fsConstants.O_CREAT |
        fsConstants.O_EXCL |
        fsConstants.O_NOFOLLOW,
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

export function writeExclusiveCopy(
  srcPath: string,
  dstPath: string,
  mode: number,
  fsOps: FsOps,
): void {
  const inFd = fsOps.openSync(srcPath, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  try {
    copyOpenFdExclusive(inFd, dstPath, mode, fsOps);
  } finally {
    fsOps.closeSync(inFd);
  }
}

export function backupExistingDestination(
  dest: string,
  prevPath: string,
  fsOps: FsOps,
): boolean {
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
        throw new InstallerError(`cannot back up unreadable destination ${dest}`, {
          cause: linkErr,
        });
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

export function inspectRegularFile(
  path: string,
  fsOps: FsOps,
): { mode: number; sha256: string } | null {
  const info = tryLstat(fsOps, path);
  if (info === null || !info.isFile()) return null;
  let fd: number;
  try {
    fd = fsOps.openSync(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  } catch (err) {
    const code = errnoCode(err);
    if (code === 'ENOENT' || code === 'EACCES' || code === 'ELOOP' || code === 'ENOTDIR')
      return null;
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
      throw new InstallerError(
        `destination ${dest} is a directory; refusing to overwrite`,
      );
    }
    if (info.isSymbolicLink()) {
      if (tryStat(fsOps, dest)?.isDirectory() === true) {
        throw new InstallerError(
          `destination ${dest} is a directory; refusing to overwrite`,
        );
      }
    } else if (!info.isFile()) {
      throw new InstallerError(
        `destination ${dest} is not a regular file; refusing to overwrite`,
      );
    }
  }
}

export function verifyInstalledFiles(
  targets: readonly InstallTarget[],
  fsOps: FsOps,
): void {
  for (const target of targets) {
    const info = tryLstat(fsOps, target.dest);
    if (info === null || !info.isFile()) {
      throw new InstallerError(
        `installed file ${target.dest} is missing or not a regular file`,
      );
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
      throw new InstallerError(
        `installed file ${target.dest} is missing or not a regular file`,
        { cause },
      );
    }
    let gotSha: string;
    try {
      const finfo = fsOps.fstatSync(fd);
      if (!finfo.isFile()) {
        throw new InstallerError(
          `installed file ${target.dest} is missing or not a regular file`,
        );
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
