import type {
  accessSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  realpathSync,
  rmdirSync,
  rmSync,
  Stats,
  statSync,
} from 'node:fs';

/**
 * The system error code a failed filesystem call carries. The installer is built into one script
 * that runs before any package exists on the machine, so it imports only `node:*` and this folder
 * and keeps its own reading. (Check: `scripts/build-installer.ts` refuses any other import.)
 */
export function errnoCode(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null || !('code' in error)) return undefined;
  return typeof error.code === 'string' ? error.code : undefined;
}

export const MACOS_APP_NAME = 'StitchWire.app';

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

export function tryLstat(
  fsOps: Pick<MacosAppFsOps, 'lstatSync'>,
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

export function tryStat(
  fsOps: Pick<MacosAppFsOps, 'statSync'>,
  path: string,
): Stats | null {
  try {
    return fsOps.statSync(path);
  } catch (err) {
    const code = errnoCode(err);
    if (code === 'ENOENT' || code === 'ENOTDIR') return null;
    throw err;
  }
}
