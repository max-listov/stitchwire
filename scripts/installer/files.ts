import type { lstatSync, Stats, statSync } from 'node:fs';
import { dirname } from 'node:path';
import { InstallerError } from './cli.ts';

/**
 * The system error code a failed filesystem call carries. The installer is built into one script
 * that runs before any package exists on the machine, so it imports only `node:*` and this folder
 * and keeps its own reading. (Check: `scripts/build-installer.ts` refuses any other import.)
 */
export function errnoCode(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null || !('code' in error)) return undefined;
  return typeof error.code === 'string' ? error.code : undefined;
}

export type FileLookup = { lstatSync: typeof lstatSync; statSync: typeof statSync };

export function tryLstat(
  fsOps: Pick<FileLookup, 'lstatSync'>,
  path: string,
): Stats | null {
  try {
    return fsOps.lstatSync(path);
  } catch (err) {
    const code = errnoCode(err);
    if (code === 'ENOENT' || code === 'ENOTDIR') return null;
    throw err;
  }
}

export function tryStat(fsOps: Pick<FileLookup, 'statSync'>, path: string): Stats | null {
  try {
    return fsOps.statSync(path);
  } catch (err) {
    const code = errnoCode(err);
    if (code === 'ENOENT' || code === 'ENOTDIR') return null;
    throw err;
  }
}

export function checkAncestorDirs(targetPath: string, fsOps: FileLookup): void {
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
