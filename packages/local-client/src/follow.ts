import type { WireFailureClassification } from '../../contracts/src/failure-classification.ts';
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
import type { EventItem } from './readers.ts';

type EventErrorFrame = Extract<EventItem, { kind: 'error' }>['frame'];

/** Where a producer's sequence stands: a new `bootId` is a new life of the producer, counted anew. */
export interface FollowPosition {
  bootId: string;
  seq: number;
}

/** Why an attempt ended: what the client met, or the refusal the node or the broker sent. */
export interface FollowProblem {
  /** In words, down to the first cause: what a person is shown while the subscription waits. */
  detail: string;
  cause: WireClientError | EventErrorFrame;
  /** True when the live subscription produced no event or gap within `silenceTimeoutMs`. */
  silence?: true;
  /** Structured StitchWire failure classification for `cause`, when available. */
  classification?: WireFailureClassification;
}

export type FollowItem =
  /**
   * How the subscription stands. `ready`: a broker lane confirmed it, so what is published from now on
   * arrives; whatever was published before is not here. `waiting`: the next attempt comes by itself.
   */
  | { kind: 'state'; state: 'opening' | 'ready' }
  | { kind: 'state'; state: 'waiting'; problem: FollowProblem; retryInMs: number }
  /** The new subscription does not continue the old one: events after `after` and before `next` are lost. */
  | { kind: 'missed'; after: FollowPosition; next: FollowPosition }
  | Extract<EventItem, { kind: 'event' | 'gap' }>;

export interface FollowOptions extends RequestOptions {
  /** The one node whose events are taken; another one ends the attempt. */
  producer?: string;
  /** The pause after the first failure; it doubles up to `maxPauseMs`. */
  minPauseMs?: number;
  maxPauseMs?: number;
  /**
   * Positive ms: detects a silent publisher while the link stays alive (`ready` state without any
   * `event` or `gap` for this long), cancels the attempt and reconnects.
   */
  silenceTimeoutMs?: number;
  /**
   * How to handle permanent StitchWire refusals (`denied`, `unsupported`, `invalid-request`):
   * - `'wait'` (default): keep retrying with growing pause up to `maxPauseMs` (a missing grant or
   *   declaration may appear later).
   * - `'stop'`: end the subscription immediately by throwing the refusal error.
   */
  onPermanentFailure?: FollowPermanentFailurePolicy;
}

function permanentEventError(frame: EventErrorFrame): WireClientError {
  const code =
    frame.refusal === 'policy' || frame.failure === 'denied'
      ? 'permission'
      : frame.refusal === 'request' || frame.failure === 'rejected'
        ? 'invalid-request'
        : 'unavailable';
  const delivery =
    frame.refusal === 'policy' || frame.refusal === 'request' ? 'not-sent' : 'unknown';
  return new WireClientError(code, frame.detail, delivery, { cause: frame });
}

/** Reads one attempt after another as one flow, and notices what fell between two of them. */
class Continuity {
  private last: FollowPosition | null = null;
  private fresh = true;

  begin(): void {
    this.fresh = true;
  }

  /** What to hand on for this item; an event that was handed on before the break is not repeated. */
  take(item: Extract<EventItem, { kind: 'event' | 'gap' }>): FollowItem[] {
    const { bootId } = item.frame;
    const [first, end] =
      item.kind === 'event'
        ? [item.frame.seq, item.frame.seq]
        : [item.frame.fromSeq, item.frame.toSeq];
    const { last } = this;
    if (item.kind === 'gap' && item.frame.reason === 'boot-change') {
      // It names the new life itself, and its range is the broker's own mark, not this reader's place.
      this.fresh = false;
      this.last = null;
      return [item];
    }
    const same = last !== null && last.bootId === bootId;
    if (this.fresh && same && end <= last.seq) return [];
    const missed =
      this.fresh && last !== null && (!same || first > last.seq + 1)
        ? [{ kind: 'missed' as const, after: last, next: { bootId, seq: first } }]
        : [];
    this.fresh = false;
    if (!same || end > last.seq) this.last = { bootId, seq: end };
    return [...missed, item];
  }
}

/**
 * A subscription that outlives its connection. It subscribes again after every end, tells its state,
 * and shows what was lost in between; it brings nothing back, because only the owner of the data can.
 *
 * By default it waits out every refusal with growing backoff (`onPermanentFailure: 'wait'`); pass
 * `onPermanentFailure: 'stop'` to end immediately on permanent refusals, and `silenceTimeoutMs` to
 * reconnect when a live subscription goes silent.
 */
export function createFollow(
  subscribe: (signal: AbortSignal) => WireFeed<EventItem>,
  options: FollowOptions,
): WireFeed<FollowItem> {
  const { producer, onPermanentFailure = 'wait' } = options;
  const { minPauseMs, maxPauseMs, silenceTimeoutMs } = validateFollowTiming(options);
  const stop = new AbortController();
  const signal =
    options.signal === undefined
      ? stop.signal
      : AbortSignal.any([options.signal, stop.signal]);
  const source = (async function* (): AsyncGenerator<FollowItem> {
    const continuity = new Continuity();
    let failures = 0;
    for (;;) {
      if (signal.aborted) break;
      yield { kind: 'state', state: 'opening' };
      if (signal.aborted) break;
      continuity.begin();
      let state: 'opening' | 'ready' = 'opening';
      let readyAt: number | null = null;
      let problem: FollowProblem | null = null;
      const attemptController = new AbortController();
      const attemptSignal = AbortSignal.any([signal, attemptController.signal]);
      const watchdog = createSilenceWatchdog(silenceTimeoutMs, () =>
        attemptController.abort(),
      );
      const feed = subscribe(attemptSignal);
      const iterator = feed[Symbol.asyncIterator]();
      try {
        watchdog.arm();
        for (;;) {
          const next = await raceWithAbort(iterator.next(), attemptSignal);
          if (next.done) break;
          const item = next.value;
          if (item.kind === 'error') {
            watchdog.disarm();
            const { classification } = classifyFollowCause(item.frame);
            problem = {
              detail: item.frame.detail,
              cause: item.frame,
              ...(classification === undefined ? {} : { classification }),
            };
            break;
          }
          if (item.kind === 'subscription') {
            if (item.frame.subscriptionState === state) continue;
            state = item.frame.subscriptionState;
            if (state === 'ready') {
              readyAt ??= performance.now();
              watchdog.disarm();
              yield { kind: 'state', state };
              if (signal.aborted) break;
              watchdog.arm();
            } else {
              watchdog.disarm();
              yield { kind: 'state', state };
              if (signal.aborted) break;
              watchdog.arm();
            }
            continue;
          }
          if (producer !== undefined && item.frame.producer !== producer)
            throw new WireClientError(
              'invalid-response',
              `Events of ${item.frame.producer} arrived on a topic followed for ${producer}`,
              'unknown',
            );
          watchdog.disarm();
          yield* continuity.take(item);
          if (signal.aborted) break;
          watchdog.arm();
        }
      } catch (error) {
        if (watchdog.triggered && !signal.aborted && silenceTimeoutMs !== undefined) {
          const silenceErr = silenceTimeoutError(silenceTimeoutMs);
          const { classification } = classifyFollowCause(silenceErr);
          problem = {
            detail: detailOfError(silenceErr),
            cause: silenceErr,
            silence: true,
            ...(classification === undefined ? {} : { classification }),
          };
        } else {
          if (!(error instanceof WireClientError) || error.code === 'closed') throw error;
          const { classification } = classifyFollowCause(error);
          problem = {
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
      if (problem === null) {
        const eofError = new WireClientError(
          'unexpected-eof',
          'Wire stream ended',
          'unknown',
        );
        const { classification } = classifyFollowCause(eofError);
        problem = {
          detail: 'The subscription ended without a reason',
          cause: eofError,
          ...(classification === undefined ? {} : { classification }),
        };
      }
      const verdict = classifyFollowCause(problem.cause);
      if (verdict.permanent && onPermanentFailure === 'stop') {
        throw problem.cause instanceof WireClientError
          ? problem.cause
          : permanentEventError(problem.cause);
      }
      // One that stood for longer than the longest pause was a good one. A shorter one counts as a
      // failure, or a lane that is let in and dropped at once would be asked without a pause.
      failures =
        readyAt !== null && performance.now() - readyAt > maxPauseMs ? 1 : failures + 1;
      const retryInMs = computeBackoffMs(
        failures,
        minPauseMs,
        maxPauseMs,
        verdict.retryAfterMs,
      );
      yield { kind: 'state', state: 'waiting', problem, retryInMs };
      await pauseFor(retryInMs, signal);
    }
    if (options.signal?.aborted === true && !stop.signal.aborted)
      throw new WireClientError('cancelled', 'Wire operation cancelled', 'unknown');
  })();
  return feedOf(source, () => stop.abort());
}
