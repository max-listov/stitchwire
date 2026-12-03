import { randomBytes } from 'node:crypto';
import {
  closeSync,
  constants,
  fchmodSync,
  fchownSync,
  fstatSync,
  fsyncSync,
  lstatSync,
  openSync,
  renameSync,
  unlinkSync,
  writeSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import { writeFileAtomicSync } from 'stitchkit/files';

/**
 * Atomically write private UTF-8 text (`0600`) to `path`, preserving the existing regular file's
 * UID/GID (or applying an explicit `targetOwner`) before the atomic rename.
 *
 * When rewriting an existing regular file under another account (such as root enrolling or updating
 * a non-root agent's `node.json`, `broker.json`, `owners.json` or fleet copy), the replacement is
 * staged in the same directory as a private dot-file, `fchownSync`'d before rename when the staged
 * inode's UID/GID differs from the desired owner, tightened to exact `0600` after `fchownSync` so
 * both chown bit clearing and restrictive umasks (e.g. `0777`) are survived, flushed with
 * `fsyncSync`, closed and renamed into place. Any error before rename closes the descriptor,
 * removes the staging file and rethrows the original OS error untouched so callers preserve exact
 * `EPERM`/`EACCES` classification and leave the previous file untouched.
 */
export function writePrivateText(
  path: string,
  text: string,
  targetOwner?: { uid: number; gid: number },
): void {
  const existing = lstatSync(path, { throwIfNoEntry: false });
  const owner = targetOwner ?? (existing?.isFile() ? { uid: existing.uid, gid: existing.gid } : undefined);
  if (owner === undefined) {
    writeFileAtomicSync(path, text, { mode: 0o600 });
    return;
  }

  // Match StitchKit's canonical dot-file staging name (`.stitchkit-<24-hex>.tmp`) so drop-in scans
  // skip it, `sweepAtomicStaging` reclaims crashed remnants, and `isAtomicStagingName` recognizes it.
  const staged = join(dirname(path), `.stitchkit-${randomBytes(12).toString('hex')}.tmp`);
  // Private from birth (`0o600`) and refuses symlink races atomically (`O_EXCL | O_NOFOLLOW`).
  const fd = openSync(
    staged,
    constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW,
    0o600,
  );
  let closed = false;
  let renamed = false;
  try {
    const bytes = Buffer.from(text, 'utf8');
    let offset = 0;
    while (offset < bytes.byteLength) {
      const written = writeSync(fd, bytes, offset, bytes.byteLength - offset);
      if (written <= 0) throw new Error(`short write to ${staged}`);
      offset += written;
    }
    // Compare against the staged inode (`fstatSync`), never against process UID/GID: macOS and
    // Linux setgid directories inherit the parent directory's GID.
    const stagedStat = fstatSync(fd);
    if (stagedStat.uid !== owner.uid || stagedStat.gid !== owner.gid) {
      fchownSync(fd, owner.uid, owner.gid);
    }
    // Always set exact `0o600` after `fchownSync` to survive chown bit clearing and umask `0o777`.
    fchmodSync(fd, 0o600);
    fsyncSync(fd);
    try {
      closeSync(fd);
    } finally {
      closed = true;
    }
    renameSync(staged, path);
    renamed = true;
  } finally {
    if (!closed) {
      try {
        closeSync(fd);
      } catch {
        // Preserve the original failure when cleanup close also fails.
      }
    }
    if (!renamed) {
      try {
        unlinkSync(staged);
      } catch {
        // Preserve the original failure when staging cleanup fails.
      }
    }
  }
}
