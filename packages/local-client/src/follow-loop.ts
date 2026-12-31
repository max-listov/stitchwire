import { causesOf } from 'stitchkit/primitives/errors';
import {
  classifyWireFailure,
  type WireFailureClassification,
} from '../../contracts/src/failure-classification.ts';
import { WireClientError } from './errors.ts';
import { WireServiceError } from './service.ts';

const DEFAULT_MIN_PAUSE_MS = 500;
/** Soon enough after a broker's restart to go unnoticed, and rare enough for a topic refused for days. */
const DEFAULT_MAX_PAUSE_MS = 15_000;

/**
 * Policy when a follow loop meets a permanent StitchWire refusal (`denied`, `unsupported`,
 * `invalid-request`, etc.): `'wait'` keeps retrying with growing backoff (useful when grants or
 * declarations may arrive later), while `'stop'` aborts immediately with the refusal error.
 */
export type FollowPermanentFailurePolicy = 'wait' | 'stop';

export interface FollowTimingConfig {
  readonly minPauseMs: number;
  readonly maxPauseMs: number;
  readonly silenceTimeoutMs: number | undefined;
}

export function validateFollowTiming(options: {
  minPauseMs?: number;
  maxPauseMs?: number;
  silenceTimeoutMs?: number;
}): FollowTimingConfig {
  const minPauseMs = options.minPauseMs ?? DEFAULT_MIN_PAUSE_MS;
  const maxPauseMs = Math.max(minPauseMs, options.maxPauseMs ?? DEFAULT_MAX_PAUSE_MS);
  if (!(minPauseMs > 0 && Number.isFinite(maxPauseMs)))
    throw new WireClientError(
      'invalid-request',
      'A pause between attempts is a positive number of milliseconds',
      'not-sent',
    );
  const { silenceTimeoutMs } = options;
  if (
    silenceTimeoutMs !== undefined &&
    !(silenceTimeoutMs > 0 && Number.isFinite(silenceTimeoutMs))
  ) {
    throw new WireClientError(
      'invalid-request',
      'A silence timeout is a positive number of milliseconds',
      'not-sent',
    );
  }
  return { minPauseMs, maxPauseMs, silenceTimeoutMs };
}

/** The client's own message names the kind of failure; what a person can act on is the deepest cause. */
export function detailOfError(error: unknown): string {
  if (error instanceof WireClientError) {
    const deepest = causesOf(error)
      .filter((link) => link instanceof Error && link.message !== '')
      .at(-1);
    return deepest instanceof Error && !error.message.includes(deepest.message)
      ? `${error.message}: ${deepest.message}`
      : error.message;
  }
  if (error instanceof WireServiceError) {
    return error.detail ?? error.message;
  }
  if (error instanceof Error) {
    return error.message || error.name;
  }
  return String(error);
}

export function pauseFor(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener('abort', done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal.addEventListener('abort', done, { once: true });
  });
}

/**
 * Settles as soon as `signal` aborts even when `work` (a caller's `open` or upstream `next()`)
 * ignores the signal. Attaches a rejection observer to `work` on abort so late rejections from an
 * abandoned promise never surface as unhandled rejections.
 */
export function raceWithAbort<T>(work: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    // tolerates: caller or watchdog already abandoned this attempt
    work.catch(() => {});
    return Promise.reject(
      signal.reason ??
        new WireClientError('cancelled', 'Wire operation cancelled', 'unknown'),
    );
  }
  return new Promise<T>((resolve, reject) => {
    let settled = false;
    const onAbort = (): void => {
      if (settled) return;
      settled = true;
      // tolerates: caller or watchdog abandoned this pending wait
      work.catch(() => {});
      reject(
        signal.reason ??
          new WireClientError('cancelled', 'Wire operation cancelled', 'unknown'),
      );
    };
    signal.addEventListener('abort', onAbort, { once: true });
    work.then(
      (value) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener('abort', onAbort);
        resolve(value);
      },
      (error) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener('abort', onAbort);
        reject(error);
      },
    );
  });
}

/**
 * Exponential backoff with 50–100% jitter so readers of a restarted node do not thundering-herd,
 * honoring an explicit `retryAfterMs` hint when larger than the jittered pause.
 */
export function computeBackoffMs(
  failures: number,
  minPauseMs: number,
  maxPauseMs: number,
  retryAfterMs?: number | null,
): number {
  const pause = Math.min(
    maxPauseMs,
    minPauseMs * 2 ** Math.min(Math.max(0, failures - 1), 30),
  );
  const jittered = Math.round(pause * (0.5 + Math.random() / 2));
  if (retryAfterMs !== undefined && retryAfterMs !== null && retryAfterMs > 0) {
    return Math.max(jittered, Math.round(retryAfterMs));
  }
  return jittered;
}

export interface SilenceWatchdog {
  readonly triggered: boolean;
  arm(): void;
  reset(): void;
  disarm(): void;
}

/**
 * Detects a live stream/subscription whose publisher has stopped emitting items for `timeoutMs`.
 * Armed only while waiting on the wire (never while the consumer itself is processing a yielded
 * item) and cleared on every item or attempt teardown so timers never leak.
 */
export function createSilenceWatchdog(
  timeoutMs: number | undefined,
  onSilence: () => void,
): SilenceWatchdog {
  let timer: ReturnType<typeof setTimeout> | null = null;
  let fired = false;
  const clear = (): void => {
    if (timer !== null) {
      clearTimeout(timer);
      timer = null;
    }
  };
  const schedule = (): void => {
    clear();
    if (timeoutMs === undefined || fired) return;
    timer = setTimeout(() => {
      timer = null;
      if (fired) return;
      fired = true;
      onSilence();
    }, timeoutMs);
  };
  return {
    get triggered() {
      return fired;
    },
    arm: schedule,
    reset: schedule,
    disarm: clear,
  };
}

export function silenceTimeoutError(timeoutMs: number): WireClientError {
  return new WireClientError(
    'timeout',
    `Wire stream silent for ${timeoutMs} ms`,
    'unknown',
  );
}

export function classifyFollowCause(cause: unknown): {
  readonly classification: WireFailureClassification | undefined;
  readonly permanent: boolean;
  readonly cancelled: boolean;
  readonly retryAfterMs: number | null;
} {
  const classification = classifyWireFailure(cause);
  return {
    classification,
    permanent: classification?.permanence === 'permanent',
    cancelled: classification?.permanence === 'cancelled',
    retryAfterMs: classification?.retryAfterMs ?? null,
  };
}
