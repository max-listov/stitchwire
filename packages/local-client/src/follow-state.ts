import type { WireFailureClassification } from '../../contracts/src/failure-classification.ts';
import { DOOR } from './door-paths.ts';
import { WireClientError } from './errors.ts';
import { createFeed, feedOf, type WireFeed } from './feed.ts';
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
import type { ClientSession } from './operation.ts';
import type { RequestOptions } from './options.ts';
import { readResponse } from './readers.ts';
import {
  type DoorStateFrame,
  DoorStateFrameSchema,
  type DoorStateSnapshot,
} from './status-readers.ts';

/** Why the local door state stream disconnected or could not open. */
export interface FollowStateProblem {
  readonly detail: string;
  readonly cause: unknown;
  /** True when the open attempt or live stream exceeded `silenceTimeoutMs`. */
  readonly silence?: true;
  /** Structured StitchWire failure classification for `cause`, when recognized. */
  readonly classification?: WireFailureClassification;
}

export type FollowStateItem =
  /** Complete current state of the local agent and visible fleet; emitted on connect and on changes. */
  | { readonly kind: 'state'; readonly state: DoorStateSnapshot }
  /**
   * The local agent door is not reachable or shut down; the feed is backing off and will reconnect
   * automatically. When the door returns, the next yielded item is a fresh `{ kind: 'state' }`.
   */
  | {
      readonly kind: 'door-unavailable';
      readonly problem: FollowStateProblem;
      readonly retryInMs: number;
    };

export interface FollowStateOptions extends RequestOptions {
  /** Initial reconnect pause after the door disappears (doubles up to `maxPauseMs`). */
  minPauseMs?: number;
  maxPauseMs?: number;
  /** Optional silence watchdog (ms); omitted by default because a quiet node emits zero frames. */
  silenceTimeoutMs?: number;
  /**
   * How to handle permanent refusals (for example `404 unsupported` from an older agent before an
   * upgrade): `'wait'` (default) retries with backoff so an upgrading door connects automatically;
   * `'stop'` throws immediately.
   */
  onPermanentFailure?: FollowPermanentFailurePolicy;
}

function readDoorStateFrame(value: unknown): DoorStateFrame {
  return readResponse(DoorStateFrameSchema, value, true);
}

/**
 * Push-based follower for the local agent's `/wire/state` stream, built on the same reconnect
 * loop primitives as `followServiceStream`.
 *
 * Yields `{ kind: 'state', state }` immediately on connect and whenever state actually changes,
 * and `{ kind: 'door-unavailable', problem, retryInMs }` whenever the local agent is restarting or
 * unreachable before reconnecting automatically.
 */
export function createFollowState(
  session: ClientSession,
  options: FollowStateOptions = {},
): WireFeed<FollowStateItem> {
  const { onPermanentFailure = 'wait' } = options;
  const { minPauseMs, maxPauseMs, silenceTimeoutMs } = validateFollowTiming(options);
  const stop = new AbortController();
  const signal =
    options.signal === undefined
      ? stop.signal
      : AbortSignal.any([options.signal, stop.signal]);

  const source = (async function* (): AsyncGenerator<FollowStateItem> {
    let failures = 0;

    for (;;) {
      if (signal.aborted) break;

      const attemptController = new AbortController();
      const attemptSignal = AbortSignal.any([signal, attemptController.signal]);
      const watchdog = createSilenceWatchdog(silenceTimeoutMs, () =>
        attemptController.abort(),
      );
      let readyAt: number | null = null;
      let attemptProblem: FollowStateProblem | null = null;

      const feed = createFeed(
        session,
        DOOR.state,
        {},
        readDoorStateFrame,
        (frame) => frame.kind === 'end',
        attemptSignal,
      );
      const iterator = feed[Symbol.asyncIterator]();

      try {
        for (;;) {
          watchdog.arm();
          const next = await raceWithAbort(iterator.next(), attemptSignal);
          watchdog.disarm();
          if (next.done) break;
          const frame = next.value;
          if (frame.kind === 'end') {
            const shutdownErr = new WireClientError(
              'unavailable',
              'Local Wire agent is shutting down',
              'unknown',
            );
            const { classification } = classifyFollowCause(shutdownErr);
            attemptProblem = {
              detail: detailOfError(shutdownErr),
              cause: shutdownErr,
              ...(classification === undefined ? {} : { classification }),
            };
            break;
          }
          if (readyAt === null) {
            readyAt = performance.now();
            failures = 0;
          }
          yield { kind: 'state', state: frame.state };
          if (signal.aborted) break;
        }
      } catch (error) {
        if (watchdog.triggered && !signal.aborted && silenceTimeoutMs !== undefined) {
          const silenceErr = silenceTimeoutError(silenceTimeoutMs);
          const { classification } = classifyFollowCause(silenceErr);
          attemptProblem = {
            detail: detailOfError(silenceErr),
            cause: silenceErr,
            silence: true,
            ...(classification === undefined ? {} : { classification }),
          };
        } else {
          if (error instanceof WireClientError && error.code === 'closed') throw error;
          if (signal.aborted) break;
          const { classification } = classifyFollowCause(error);
          attemptProblem = {
            detail: detailOfError(error),
            cause: error,
            ...(classification === undefined ? {} : { classification }),
          };
        }
      } finally {
        watchdog.disarm();
        if (!attemptController.signal.aborted) attemptController.abort();
        feed.close();
      }

      if (signal.aborted) break;

      if (attemptProblem === null) {
        const eofError = new WireClientError(
          'unexpected-eof',
          'Local Wire state stream closed',
          'unknown',
        );
        const { classification } = classifyFollowCause(eofError);
        attemptProblem = {
          detail: detailOfError(eofError),
          cause: eofError,
          ...(classification === undefined ? {} : { classification }),
        };
      }

      const verdict = classifyFollowCause(attemptProblem.cause);
      if (verdict.cancelled) throw attemptProblem.cause;
      if (verdict.permanent && onPermanentFailure === 'stop') {
        throw attemptProblem.cause;
      }

      const livedMs = readyAt === null ? 0 : performance.now() - readyAt;
      failures = livedMs > maxPauseMs ? 1 : failures + 1;
      const retryInMs = computeBackoffMs(
        failures,
        minPauseMs,
        maxPauseMs,
        verdict.retryAfterMs,
      );
      yield { kind: 'door-unavailable', problem: attemptProblem, retryInMs };
      await pauseFor(retryInMs, signal);
    }

    if (options.signal?.aborted === true && !stop.signal.aborted) {
      throw new WireClientError('cancelled', 'Wire operation cancelled', 'unknown');
    }
  })();

  return feedOf(source, () => stop.abort());
}
