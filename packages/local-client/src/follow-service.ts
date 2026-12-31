import {
  isPlannedStreamEnd,
  streamEndReasonOf,
  type WireFailureClassification,
} from '../../contracts/src/failure-classification.ts';
import type { NonCompletedStreamTerminalReason } from '../../contracts/src/protocol/stream-reason.ts';
import { WireClientError } from './errors.ts';
import { feedOf, type WireFeed } from './feed.ts';
import {
  classifyFollowCause,
  computeBackoffMs,
  createSilenceWatchdog,
  detailOfError,
  type FollowPermanentFailurePolicy,
  pauseFor,
  raceWithAbort,
  silenceTimeoutError,
  validateFollowTiming,
} from './follow-loop.ts';
import type { RequestOptions } from './options.ts';

/** How a caller handles an error that StitchWire did not classify (e.g. an application `LAGGED` error). */
export type FollowServiceErrorDecision =
  'rotate' | 'retry' | 'stop' | { readonly action: 'retry'; readonly delayMs?: number };

export interface FollowServiceProblem {
  readonly detail: string;
  readonly cause: unknown;
  /** True when the live attempt produced no item (or `open` did not settle) within `silenceTimeoutMs`. */
  readonly silence?: true;
  /** Structured StitchWire failure classification for `cause`, when recognized. */
  readonly classification?: WireFailureClassification;
}

export type FollowServiceItem<T> =
  | { readonly kind: 'state'; readonly state: 'opening' | 'ready' }
  /**
   * The attempt reached a planned lifetime cap (`plannedEnd: true`), a post-progress byte ceiling
   * (`limit`), or a caller-requested `'rotate'` after living at least `minPauseMs`; the next
   * `open(signal)` starts immediately.
   */
  | {
      readonly kind: 'state';
      readonly state: 'rotating';
      readonly reason: NonCompletedStreamTerminalReason;
    }
  | {
      readonly kind: 'state';
      readonly state: 'waiting';
      readonly problem: FollowServiceProblem;
      readonly retryInMs: number;
    }
  | { readonly kind: 'item'; readonly value: T };

export interface FollowServiceOptions extends RequestOptions {
  /** The pause after the first failure; doubles up to `maxPauseMs`. */
  minPauseMs?: number;
  maxPauseMs?: number;
  /**
   * Positive ms: detects a hung `open(signal)` or a silent service stream while the connection
   * stays open, cancels the attempt (releasing agent/broker slots) and reconnects. Disarmed while
   * the caller processes each yielded item so a slow consumer does not trigger publisher silence.
   */
  silenceTimeoutMs?: number;
  /**
   * How to handle permanent StitchWire refusals (`denied`, `unsupported`, `invalid-request`, or
   * a `limit` failure before any complete item was delivered):
   * - `'stop'` (default): end the stream immediately by throwing the refusal error.
   * - `'wait'`: keep retrying with growing pause up to `maxPauseMs`.
   */
  onPermanentFailure?: FollowPermanentFailurePolicy;
  /**
   * What to do when `open(signal)` completes cleanly without error:
   * - `'stop'` (default): end the feed cleanly.
   * - `'reconnect'`: back off and call `open(signal)` again (for watch streams whose owner closes cleanly).
   */
  onComplete?: 'stop' | 'reconnect';
  /**
   * Decides what to do with errors not recognized by StitchWire (such as an owner-level `LAGGED`
   * cursor error or an upstream stream-lifetime error). Without it, unrecognized errors stop the
   * loop and are rethrown.
   */
  onError?: (
    error: unknown,
    context: { readonly itemsInAttempt: number; readonly attempt: number },
  ) => FollowServiceErrorDecision | undefined;
}

/**
 * Continues a typed service stream across planned `lifetimeMs` rotations, post-progress `limit`
 * boundaries, silent stalls and transient transport drops while leaving cursor ownership with the
 * caller.
 *
 * Each `open(signal)` runs strictly AFTER the caller has consumed the last yielded item of the
 * previous attempt, so cursor updates made in the caller's loop body are always visible before the
 * next attempt opens. Zero-pause rotation only occurs when an attempt lived at least `minPauseMs`,
 * preventing tight spin loops when an owner emits a snapshot and hits a limit immediately.
 */
export function followServiceStream<T>(
  open: (signal: AbortSignal) => AsyncIterable<T> | Promise<AsyncIterable<T>>,
  options: FollowServiceOptions = {},
): WireFeed<FollowServiceItem<T>> {
  const { onPermanentFailure = 'stop', onComplete = 'stop', onError } = options;
  const { minPauseMs, maxPauseMs, silenceTimeoutMs } = validateFollowTiming(options);
  const stop = new AbortController();
  const signal =
    options.signal === undefined
      ? stop.signal
      : AbortSignal.any([options.signal, stop.signal]);

  const source = (async function* (): AsyncGenerator<FollowServiceItem<T>> {
    let attempt = 0;
    let failures = 0;

    async function* waitBeforeRetry(
      problem: FollowServiceProblem,
      livedMs: number,
      retryAfterMs?: number | null,
      customDelayMs?: number,
    ): AsyncGenerator<FollowServiceItem<T>> {
      failures = livedMs > maxPauseMs ? 1 : failures + 1;
      const retryInMs =
        customDelayMs !== undefined &&
        customDelayMs >= 0 &&
        Number.isFinite(customDelayMs)
          ? customDelayMs
          : computeBackoffMs(failures, minPauseMs, maxPauseMs, retryAfterMs);
      yield { kind: 'state', state: 'waiting', problem, retryInMs };
      await pauseFor(retryInMs, signal);
    }

    for (;;) {
      if (signal.aborted) break;
      attempt += 1;
      yield { kind: 'state', state: 'opening' };
      if (signal.aborted) break;

      const attemptController = new AbortController();
      const attemptSignal = AbortSignal.any([signal, attemptController.signal]);
      const watchdog = createSilenceWatchdog(silenceTimeoutMs, () =>
        attemptController.abort(),
      );
      let readyAt: number | null = null;
      let itemsInAttempt = 0;
      let iterator: AsyncIterator<T> | null = null;
      let completedCleanly = false;
      let attemptError: { readonly caught: unknown } | null = null;

      try {
        // Watchdog and abort race cover `open(signal)` as well as every `iterator.next()`, so a
        // hung open or a source that ignores `AbortSignal` still reconnects and stops promptly.
        watchdog.arm();
        const iterable = await raceWithAbort(
          Promise.resolve().then(() => open(attemptSignal)),
          attemptSignal,
        );
        watchdog.disarm();
        if (signal.aborted) break;
        readyAt = performance.now();
        yield { kind: 'state', state: 'ready' };
        if (signal.aborted) break;

        iterator = iterable[Symbol.asyncIterator]();
        for (;;) {
          // Arm only while waiting on the upstream iterator; disarm across `yield` so slow
          // consumers processing an item do not falsely trip the publisher silence watchdog.
          watchdog.arm();
          const next = await raceWithAbort(iterator.next(), attemptSignal);
          watchdog.disarm();
          if (next.done) {
            completedCleanly = true;
            break;
          }
          itemsInAttempt += 1;
          yield { kind: 'item', value: next.value };
          if (signal.aborted) break;
        }
      } catch (error) {
        attemptError = { caught: error };
      } finally {
        watchdog.disarm();
        const abortedAttempt = attemptController.signal.aborted || signal.aborted;
        if (!attemptController.signal.aborted) attemptController.abort();
        if (iterator !== null && !completedCleanly) {
          const cleanup = iterator.return?.();
          if (cleanup !== undefined) {
            if (abortedAttempt) {
              // Do not block cancellation or silence recovery on a source whose `return()` hangs.
              // tolerates: best-effort background cleanup of an abandoned upstream iterator
              void cleanup.catch(() => {});
            } else {
              // tolerates: best-effort cleanup of an already-failed upstream iterator
              await cleanup.catch(() => {});
            }
          }
        }
      }

      if (signal.aborted) break;

      const livedMs = readyAt === null ? 0 : performance.now() - readyAt;

      if (completedCleanly) {
        if (onComplete === 'stop') return;
        const eofError = new WireClientError(
          'unexpected-eof',
          'Wire service stream completed',
          'unknown',
        );
        const { classification } = classifyFollowCause(eofError);
        yield* waitBeforeRetry(
          {
            detail: detailOfError(eofError),
            cause: eofError,
            ...(classification === undefined ? {} : { classification }),
          },
          itemsInAttempt > 0 ? maxPauseMs + 1 : livedMs,
        );
        continue;
      }

      const caught = attemptError?.caught;

      // 1. Live silence watchdog fired on `open(signal)` or `iterator.next()`.
      if (watchdog.triggered && silenceTimeoutMs !== undefined) {
        const silenceErr = silenceTimeoutError(silenceTimeoutMs);
        const { classification } = classifyFollowCause(silenceErr);
        yield* waitBeforeRetry(
          {
            detail: detailOfError(silenceErr),
            cause: silenceErr,
            silence: true,
            ...(classification === undefined ? {} : { classification }),
          },
          livedMs,
        );
        continue;
      }

      // 2. Structured planned lifetime end (protocol 2+ `plannedEnd: true`).
      // Rotate without pause ONLY when the attempt lived at least `minPauseMs`; shorter cycles
      // fall back to growing backoff to prevent a tight spin loop.
      if (isPlannedStreamEnd(caught)) {
        const reason = streamEndReasonOf(caught) ?? 'timeout';
        if (livedMs >= minPauseMs) {
          failures = 0;
          yield { kind: 'state', state: 'rotating', reason };
          continue;
        }
        const { classification } = classifyFollowCause(caught);
        yield* waitBeforeRetry(
          {
            detail: detailOfError(caught),
            cause: caught,
            ...(classification === undefined ? {} : { classification }),
          },
          livedMs,
        );
        continue;
      }

      // 3. Stream byte ceiling (`limit`): continue if >= 1 complete item was delivered (rotating
      // without pause only when the attempt lived at least `minPauseMs`; otherwise backing off);
      // with 0 items, retrying would loop forever so permanent policy applies.
      if (streamEndReasonOf(caught) === 'limit') {
        if (itemsInAttempt > 0) {
          if (livedMs >= minPauseMs) {
            failures = 0;
            yield { kind: 'state', state: 'rotating', reason: 'limit' };
            continue;
          }
          const { classification } = classifyFollowCause(caught);
          yield* waitBeforeRetry(
            {
              detail: detailOfError(caught),
              cause: caught,
              ...(classification === undefined ? {} : { classification }),
            },
            livedMs,
          );
          continue;
        }
        if (onPermanentFailure === 'stop') throw caught;
        const { classification } = classifyFollowCause(caught);
        yield* waitBeforeRetry(
          {
            detail: detailOfError(caught),
            cause: caught,
            ...(classification === undefined ? {} : { classification }),
          },
          livedMs,
        );
        continue;
      }

      // 4. Any recognized StitchWire failure (including protocol-1 0.70.0 timeout without `planned`).
      const verdict = classifyFollowCause(caught);
      if (verdict.classification !== undefined) {
        if (caught instanceof WireClientError && caught.code === 'closed') throw caught;
        if (verdict.cancelled) throw caught;
        if (verdict.permanent && onPermanentFailure === 'stop') throw caught;
        yield* waitBeforeRetry(
          {
            detail: detailOfError(caught),
            cause: caught,
            classification: verdict.classification,
          },
          livedMs,
          verdict.retryAfterMs,
        );
        continue;
      }

      // 5. Foreign (non-StitchWire) error: caller's `onError` decides; without it, stop and rethrow.
      const decision = onError?.(caught, { itemsInAttempt, attempt });
      if (decision === undefined || decision === 'stop') throw caught;
      if (decision === 'rotate') {
        if (livedMs >= minPauseMs) {
          failures = 0;
          yield { kind: 'state', state: 'rotating', reason: 'timeout' };
          continue;
        }
        yield* waitBeforeRetry({ detail: detailOfError(caught), cause: caught }, livedMs);
        continue;
      }
      const customDelay = typeof decision === 'object' ? decision.delayMs : undefined;
      yield* waitBeforeRetry(
        { detail: detailOfError(caught), cause: caught },
        livedMs,
        null,
        customDelay,
      );
    }

    if (options.signal?.aborted === true && !stop.signal.aborted)
      throw new WireClientError('cancelled', 'Wire operation cancelled', 'unknown');
  })();

  return feedOf(source, () => stop.abort());
}
