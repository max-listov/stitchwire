import { dirname } from 'node:path';
import { InstallerError } from './cli.ts';
import { tryLstat, tryStat } from './files.ts';
import {
  backupExistingDestination,
  checkDestSlots,
  type FsOps,
  type InstallTarget,
  verifyInstalledFiles,
  writeExclusiveCopy,
} from './install.ts';
import { throwIfAborted } from './process.ts';
import type { InstallTransaction } from './transaction.ts';

/** Executes Phase 2: the atomic replacement of the changed files, proved before it is kept. */
export async function performPhase2Swap(params: {
  targets: readonly InstallTarget[];
  pendingIndices: readonly number[];
  destPaths: readonly string[];
  tx: InstallTransaction;
  fsOps: FsOps;
  /** Proves the replaced files in use; a failure puts the previous ones back. */
  confirm: () => Promise<void>;
  signal?: AbortSignal;
}): Promise<void> {
  const { targets, pendingIndices, destPaths, tx, fsOps, confirm, signal } = params;

  checkDestSlots(destPaths, fsOps);
  for (const index of pendingIndices) {
    const target = targets[index];
    const paths = tx.targets[index];
    if (target === undefined || paths === undefined) continue;
    fsOps.mkdirSync(dirname(target.dest), { recursive: true });
    writeExclusiveCopy(target.staged, paths.installPath, target.mode, fsOps);
    backupExistingDestination(target.dest, paths.prevPath, fsOps);
  }

  checkDestSlots(destPaths, fsOps);
  throwIfAborted(signal);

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

  verifyInstalledFiles(targets, fsOps);
  throwIfAborted(signal);
  await confirm();
  throwIfAborted(signal);
  tx.commit();
}
