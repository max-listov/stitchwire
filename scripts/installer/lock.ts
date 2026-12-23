import { createHash } from 'node:crypto';
import {
  linkSync,
  mkdirSync,
  readFileSync,
  renameSync,
  rmdirSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import { InstallerError, RefusalError } from './cli.ts';

export const LOCK_FILE = '.stitchwire-install.lock';
/** Each level needs one more installer killed inside a takeover; more than this is not a crash. */
const MAX_TAKEOVERS = 3;

type Owner = { pid: number; started: string };

/**
 * When a process started, so a pid the system gave to someone else is not read as the lock's owner.
 * Empty when `ps` cannot say; a live pid then counts as the owner, which only ever refuses.
 */
function startedAt(pid: number): string {
  try {
    const shown = Bun.spawnSync(['ps', '-o', 'lstart=', '-p', String(pid)], {
      env: { PATH: '/usr/bin:/bin', LC_ALL: 'C', TZ: 'UTC' },
      stdout: 'pipe',
      stderr: 'ignore',
    });
    return shown.exitCode === 0 ? shown.stdout.toString().trim() : '';
  } catch {
    return '';
  }
}

function parseOwner(text: string): Owner | null {
  try {
    const value: unknown = JSON.parse(text);
    if (typeof value !== 'object' || value === null) return null;
    const pid: unknown = Reflect.get(value, 'pid');
    const started: unknown = Reflect.get(value, 'started');
    return Number.isSafeInteger(pid) && Number(pid) > 0 && typeof started === 'string'
      ? { pid: Number(pid), started }
      : null;
  } catch {
    return null;
  }
}

function isAlive(owner: Owner): boolean {
  try {
    process.kill(owner.pid, 0);
  } catch (error) {
    // EPERM is a live process of another user.
    if (error instanceof Error && Reflect.get(error, 'code') === 'ESRCH') return false;
  }
  const started = startedAt(owner.pid);
  return owner.started === '' || started === '' || started === owner.started;
}

function readText(path: string): string | null {
  try {
    return readFileSync(path, 'utf8');
  } catch (error) {
    if (error instanceof Error && Reflect.get(error, 'code') === 'ENOENT') return null;
    throw error;
  }
}

const detailOf = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

function removeQuietly(path: string): void {
  try {
    unlinkSync(path);
  } catch {
    // Already gone.
  }
}

/** Publish `source` at `path` complete or not at all; false when something already holds the name. */
function linkExclusively(source: string, path: string): boolean {
  try {
    linkSync(source, path);
    return true;
  } catch (error) {
    if (error instanceof Error && Reflect.get(error, 'code') === 'EEXIST') return false;
    throw error;
  }
}

/** Remove the directories this run created, innermost first, while they are still empty. */
function removeCreated(created: string | undefined, prefix: string): void {
  if (created === undefined) return;
  for (let path = prefix; path.startsWith(created); path = dirname(path)) {
    try {
      rmdirSync(path);
    } catch {
      return;
    }
  }
}

/**
 * Hold `path` with the file `mine`, or refuse. A lock whose process is dead is replaced in place, and
 * only by the one that holds the claim on that very lock: the claim is named after the lock's content,
 * so a rival that read the dead lock too late finds another content under its claim and leaves the
 * live lock alone. A claim is a lock of the same kind, so one left by a killed installer is taken
 * over the same way.
 */
function hold(path: string, mine: string, prefix: string, depth = 0): void {
  if (linkExclusively(mine, path)) return;
  const seen = readText(path);
  if (seen === null || depth === MAX_TAKEOVERS)
    throw new RefusalError(`another installation into ${prefix} is starting`);
  const owner = parseOwner(seen);
  if (owner === null)
    throw new RefusalError(`${path} is not an installer's lock; remove it to continue`);
  if (isAlive(owner))
    throw new RefusalError(
      `another installation into ${prefix} is running (pid ${owner.pid})`,
    );
  const digest = createHash('sha256').update(seen).digest('hex').slice(0, 16);
  const claim = join(prefix, `${LOCK_FILE}.claim.${digest}`);
  hold(claim, mine, prefix, depth + 1);
  try {
    if (readText(path) !== seen)
      throw new RefusalError(`another installation into ${prefix} is starting`);
    // A second name of the same file, so `mine` stays for the caller and the replacement is one step.
    const next = `${mine}.${depth}`;
    linkSync(mine, next);
    renameSync(next, path);
  } finally {
    removeQuietly(claim);
  }
}

/**
 * One installation per prefix at a time: a second one is refused at once, never queued. The lock
 * names its process, so one left by a killed installer is taken over instead of needing a hand.
 * Returns the release.
 */
export function acquireInstallLock(prefix: string, suffix: string): () => void {
  const lock = join(prefix, LOCK_FILE);
  const mine = join(prefix, `${LOCK_FILE}.${suffix}`);
  let created: string | undefined;
  try {
    created = mkdirSync(prefix, { recursive: true });
  } catch (cause) {
    throw new InstallerError(
      `cannot create the installation prefix ${prefix}: ${detailOf(cause)}`,
      {
        cause,
      },
    );
  }
  // The suffix makes the content of every lock its own, also for two runs of one process.
  const text = JSON.stringify({
    pid: process.pid,
    started: startedAt(process.pid),
    run: suffix,
  });
  let held = false;
  try {
    writeFileSync(mine, text, { flag: 'wx', mode: 0o600 });
    hold(lock, mine, prefix);
    held = true;
  } catch (error) {
    if (error instanceof InstallerError) throw error;
    throw new InstallerError(
      `cannot lock the installation prefix ${prefix}: ${detailOf(error)}`,
      {
        cause: error,
      },
    );
  } finally {
    removeQuietly(mine);
    if (!held) removeCreated(created, prefix);
  }
  return () => {
    if (readText(lock) === text) removeQuietly(lock);
    removeCreated(created, prefix);
  };
}
