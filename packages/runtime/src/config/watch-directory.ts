import { lstatSync, readlinkSync, realpathSync, statSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { type OpenedWatch, watchFile, watching } from 'stitchkit/files';
import { errnoOf } from 'stitchkit/primitives';

/** Matches `watchFile` debounce so multi-step edits settle before reading. */
const DEFAULT_SETTLE_MS = 50;
/** Single catch-up read after opening a directory watch, for entries written during arming. */
const LATE_LOOK_MS = 250;
/** Backoff bounds when watching an existing directory is refused (e.g. `EACCES`). */
const MIN_RETRY_MS = 1_000;
const MAX_RETRY_MS = 30_000;

export interface WatchDirectoryOptions {
  /** Debounce window after directory events; defaults to 50 ms. */
  readonly settleMs?: number;
  /** Optional filename filter inside the watched directory; `null` names always pass through. */
  readonly acceptName?: (name: string) => boolean;
  /** Called once when watching fails until it succeeds again. */
  readonly onError?: (error: unknown) => void;
  /** Whether watches and settle timers keep the event loop alive. Default `false`. */
  readonly keepAlive?: boolean;
}

/**
 * Watches a drop-in directory (including symlinks to directories and symlink-target swaps) and its
 * entries without periodic polling, built on StitchKit's `watchFile` and shared `watching` registry:
 * - `watchFile(dir, ...)` tracks the path's appearance, missing ancestors, symlink replacement,
 *   deletion and recreation (`rm -rf` + `mkdir`), and `watching.onMissed`.
 * - When `dir` is a symlink, a companion `watchFile(resolvedTarget, ...)` tracks the target's own
 *   appearance, deletion and recreation.
 * - A single `watching.open(realTarget, ...)` tracks entries created, edited in place, replaced
 *   via atomic rename, or removed inside the resolved directory, rebinding whenever the target
 *   directory's `dev:ino:birthtime` identity changes.
 */
export function watchDirectory(
  dir: string,
  changed: () => void,
  options: WatchDirectoryOptions = {},
): () => void {
  const settleMs = options.settleMs ?? DEFAULT_SETTLE_MS;
  const keepAlive = options.keepAlive ?? false;
  const acceptName = options.acceptName;

  let stopped = false;
  let innerWatch: OpenedWatch | undefined;
  let innerIdentity: string | null = null;
  let innerFailed = false;
  let targetWatchPath: string | null = null;
  let targetStop: (() => void) | undefined;
  let retryDelayMs = MIN_RETRY_MS;
  let settleTimer: ReturnType<typeof setTimeout> | undefined;
  let lateTimer: ReturnType<typeof setTimeout> | undefined;
  let retryTimer: ReturnType<typeof setTimeout> | undefined;

  const armTimer = (fn: () => void, delayMs: number): ReturnType<typeof setTimeout> => {
    const timer = setTimeout(fn, delayMs);
    if (!keepAlive) timer.unref();
    return timer;
  };

  const closeInner = (): void => {
    if (innerWatch !== undefined) {
      innerWatch.close();
      innerWatch = undefined;
    }
    innerIdentity = null;
  };

  const closeTargetWatch = (): void => {
    targetStop?.();
    targetStop = undefined;
    targetWatchPath = null;
  };

  const syncTargetWatch = (): void => {
    let nextTarget: string | null = null;
    try {
      const linkInfo = lstatSync(dir);
      if (linkInfo.isSymbolicLink()) {
        const resolved = resolve(dirname(dir), readlinkSync(dir));
        if (resolved !== resolve(dir)) nextTarget = resolved;
      }
    } catch {
      nextTarget = null;
    }
    if (nextTarget === targetWatchPath) return;
    closeTargetWatch();
    if (nextTarget === null || stopped) return;
    targetWatchPath = nextTarget;
    targetStop = watchFile(
      nextTarget,
      () => {
        if (stopped) return;
        syncInner();
        changed();
      },
      { settleMs, keepAlive, onError: options.onError },
    );
  };

  const scheduleNotify = (): void => {
    if (stopped || settleTimer !== undefined) return;
    settleTimer = armTimer(() => {
      settleTimer = undefined;
      if (stopped) return;
      syncInner();
      changed();
    }, settleMs);
  };

  const scheduleLate = (): void => {
    if (stopped) return;
    if (lateTimer !== undefined) clearTimeout(lateTimer);
    lateTimer = armTimer(() => {
      lateTimer = undefined;
      if (stopped) return;
      syncInner();
      changed();
    }, LATE_LOOK_MS);
  };

  const handleInnerError = (error: unknown): void => {
    closeInner();
    if (stopped) return;
    const code = errnoOf(error);
    if (code === 'ENOENT' || code === 'ENOTDIR') {
      scheduleLate();
      return;
    }
    const first = !innerFailed;
    innerFailed = true;
    if (retryTimer === undefined) {
      const delay = retryDelayMs;
      retryDelayMs = Math.min(MAX_RETRY_MS, retryDelayMs * 2);
      retryTimer = armTimer(() => {
        retryTimer = undefined;
        if (stopped) return;
        syncInner();
        changed();
      }, delay);
    }
    if (first) options.onError?.(error);
  };

  const syncInner = (): void => {
    if (stopped) return;
    syncTargetWatch();
    let identity: string | null = null;
    let watchPath: string | null = null;
    try {
      // `statSync` follows symlinks so a symlinked drop-in directory resolves to its target.
      const info = statSync(dir);
      if (info.isDirectory()) {
        // Linux gives a directory made again the inode number of the removed one, and the watch on the
        // removed one hears nothing. Its birth, unlike ctime, stays the same while entries change.
        identity = `${info.dev}:${info.ino}:${info.birthtimeMs}`;
        watchPath = realpathSync(dir);
      }
    } catch (error) {
      const code = errnoOf(error);
      if (code !== 'ENOENT' && code !== 'ENOTDIR' && code !== 'ELOOP') {
        handleInnerError(error);
        return;
      }
      identity = null;
    }
    if (identity === null || watchPath === null) {
      closeInner();
      return;
    }
    if (innerWatch !== undefined && innerIdentity === identity) return;
    closeInner();
    try {
      const opened = watching.open(
        watchPath,
        (_event, name) => {
          if (stopped || innerWatch !== opened) return;
          if (name === null || acceptName === undefined || acceptName(name)) {
            scheduleNotify();
          }
        },
        { persistent: keepAlive },
      );
      innerWatch = opened;
      innerIdentity = identity;
      innerFailed = false;
      retryDelayMs = MIN_RETRY_MS;
      if (retryTimer !== undefined) {
        clearTimeout(retryTimer);
        retryTimer = undefined;
      }
      opened.on('error', (error) => {
        if (innerWatch === opened) handleInnerError(error);
      });
      scheduleLate();
    } catch (error) {
      handleInnerError(error);
    }
  };

  const stopOuter = watchFile(
    dir,
    () => {
      if (stopped) return;
      syncInner();
      changed();
    },
    { settleMs, keepAlive, onError: options.onError },
  );
  const stopMissed = watching.onMissed(() => {
    if (stopped) return;
    scheduleNotify();
  });

  syncInner();

  return () => {
    stopped = true;
    stopMissed();
    stopOuter();
    closeTargetWatch();
    closeInner();
    if (settleTimer !== undefined) clearTimeout(settleTimer);
    if (lateTimer !== undefined) clearTimeout(lateTimer);
    if (retryTimer !== undefined) clearTimeout(retryTimer);
    settleTimer = undefined;
    lateTimer = undefined;
    retryTimer = undefined;
  };
}
