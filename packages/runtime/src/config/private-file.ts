import { type WriteFileAtomicOwner, writeFileAtomicSync } from 'stitchkit/files';

/**
 * Atomically write private UTF-8 text (`0600`) to `path`, preserving the existing regular file's
 * UID/GID (or applying an explicit `targetOwner`) before the atomic rename.
 *
 * Delegates directly to `stitchkit/files` `writeFileAtomicSync` so root enrollment, fleet
 * projection and config updates preserve non-root ownership and exact `0600` mode (including under
 * restrictive umasks) while propagating raw OS errors (`EPERM`/`EACCES`) on failure.
 */
export function writePrivateText(
  path: string,
  text: string,
  targetOwner?: WriteFileAtomicOwner,
): void {
  writeFileAtomicSync(path, text, { mode: 0o600, owner: targetOwner ?? 'preserve' });
}
