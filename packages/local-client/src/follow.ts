import { causesOf } from 'stitchkit/primitives';
import { WireClientError } from './errors.ts';
import { feedOf, type WireFeed } from './feed.ts';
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
}

const DEFAULT_MIN_PAUSE_MS = 500;
/** Soon enough after a broker's restart to go unnoticed, and rare enough for a topic refused for days. */
const DEFAULT_MAX_PAUSE_MS = 15_000;

/** The client's own message names the kind of failure; what a person can act on is the deepest cause. */
function detailOf(error: WireClientError): string {
  const deepest = causesOf(error)
    .filter((link) => link instanceof Error && link.message !== '')
    .at(-1);
  return deepest instanceof Error && !error.message.includes(deepest.message)
    ? `${error.message}: ${deepest.message}`
    : error.message;
}

function pauseFor(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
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
 * It gives up on no refusal: a grant or a declaration that is missing now may be there in a minute. It
 * ends when it is closed or its signal aborts, and when the client itself is closed.
 */
export function createFollow(
  subscribe: (signal: AbortSignal) => WireFeed<EventItem>,
  options: FollowOptions,
): WireFeed<FollowItem> {
  const { producer, minPauseMs = DEFAULT_MIN_PAUSE_MS } = options;
  const maxPauseMs = Math.max(minPauseMs, options.maxPauseMs ?? DEFAULT_MAX_PAUSE_MS);
  if (!(minPauseMs > 0 && Number.isFinite(maxPauseMs)))
    throw new WireClientError(
      'invalid-request',
      'A pause between attempts is a positive number of milliseconds',
      'not-sent',
    );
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
      continuity.begin();
      let state: 'opening' | 'ready' = 'opening';
      let readyAt: number | null = null;
      let problem: FollowProblem | null = null;
      const feed = subscribe(signal);
      try {
        for await (const item of feed) {
          if (item.kind === 'error') {
            problem = { detail: item.frame.detail, cause: item.frame };
            break;
          }
          if (item.kind === 'subscription') {
            if (item.frame.subscriptionState === state) continue;
            state = item.frame.subscriptionState;
            if (state === 'ready') readyAt ??= performance.now();
            yield { kind: 'state', state };
            continue;
          }
          if (producer !== undefined && item.frame.producer !== producer)
            throw new WireClientError(
              'invalid-response',
              `Events of ${item.frame.producer} arrived on a topic followed for ${producer}`,
              'unknown',
            );
          yield* continuity.take(item);
        }
      } catch (error) {
        if (!(error instanceof WireClientError) || error.code === 'closed') throw error;
        problem = { detail: detailOf(error), cause: error };
      } finally {
        feed.close();
      }
      if (signal.aborted) break;
      // One that stood for longer than the longest pause was a good one. A shorter one counts as a
      // failure, or a lane that is let in and dropped at once would be asked without a pause.
      failures =
        readyAt !== null && performance.now() - readyAt > maxPauseMs ? 1 : failures + 1;
      const pause = Math.min(maxPauseMs, minPauseMs * 2 ** Math.min(failures - 1, 30));
      // Spread, so that the readers of a node that restarted do not all come back at once.
      const retryInMs = Math.round(pause * (0.5 + Math.random() / 2));
      problem ??= {
        detail: 'The subscription ended without a reason',
        cause: new WireClientError('unexpected-eof', 'Wire stream ended', 'unknown'),
      };
      yield { kind: 'state', state: 'waiting', problem, retryInMs };
      await pauseFor(retryInMs, signal);
    }
    if (options.signal?.aborted === true && !stop.signal.aborted)
      throw new WireClientError('cancelled', 'Wire operation cancelled', 'unknown');
  })();
  return feedOf(source, () => stop.abort());
}
