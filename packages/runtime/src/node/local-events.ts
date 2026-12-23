import { createBoundedChannel } from 'stitchkit/application';
import type { LocalEventDeliveryCounts } from '../../../contracts/src/door/results.ts';
import { MAX_EVENT_BYTES } from '../../../contracts/src/protocol/bounds.ts';
import type { EventFrame, EventGap } from '../../../contracts/src/protocol/event.ts';
import { eventGap } from '../../../contracts/src/protocol/event.ts';
import { eventDeliverySize } from '../event-delivery-size.ts';
import { wireLogger } from '../logger.ts';
import type { EventDelivery } from './event-consumer.ts';

export type LocalLanePushOutcome = 'accepted' | 'dropped' | 'closed';

/**
 * Synchronous receipt returned by `LocalEventBus.publish`.
 *
 * `accepted` and `dropped` carry counts already decided synchronously (standalone lanes and any
 * `LocalEventLane` that overflowed immediately). `settled()` resolves the complete counts once any
 * shared `SharedEventSource` downstream has fanned out the frame across its readers.
 */
export interface LocalPublishReceipt {
  accepted: number;
  dropped: number;
  settled(): Promise<LocalEventDeliveryCounts>;
}

/**
 * Downstream settlement bridge from a `LocalEventLane` through `MultiHomeEventConsumer` to
 * `SharedEventSource`.
 *
 * Wire `EventFrame` objects are strict schemas and never carry internal metadata; instead, each
 * accepted frame is tracked under its `(bootId, seq)` identity in a bounded FIFO queue and settled
 * on fan-out, duplicate/stale discard, or downstream shutdown so pending promises never leak.
 */
export interface LocalDeliveryTracker {
  /** Current number of live readers behind this lane, used when `LocalEventLane` itself overflows. */
  readerCount(): number;
  /** Register one frame accepted by `LocalEventLane` and return its settlement promise. */
  track(frame: Pick<EventFrame, 'bootId' | 'seq'>): Promise<LocalEventDeliveryCounts>;
  /** Resolve the oldest pending entry for this frame with its reader fan-out counts. */
  settle(
    frame: Pick<EventFrame, 'bootId' | 'seq'>,
    counts: LocalEventDeliveryCounts,
  ): void;
  /** Resolve the oldest pending entry for a frame dropped as duplicate or stale before fan-out. */
  discard(frame: Pick<EventFrame, 'bootId' | 'seq'>): void;
  /** Resolve every remaining pending entry as zero counts when the downstream closes. */
  close(): void;
}

const ZERO_COUNTS: LocalEventDeliveryCounts = { accepted: 0, dropped: 0 };

function frameKey(frame: Pick<EventFrame, 'bootId' | 'seq'>): string {
  return `${frame.bootId}\0${frame.seq}`;
}

/** Bounded per-lane settlement tracker bridging `LocalEventLane` and `SharedEventSource`. */
export class LocalEventDeliveryTracker implements LocalDeliveryTracker {
  private readonly pending = new Map<
    string,
    Array<(counts: LocalEventDeliveryCounts) => void>
  >();
  private closed = false;

  constructor(private readonly getReaderCount: () => number) {}

  readerCount(): number {
    return this.getReaderCount();
  }

  track(frame: Pick<EventFrame, 'bootId' | 'seq'>): Promise<LocalEventDeliveryCounts> {
    if (this.closed) return Promise.resolve({ ...ZERO_COUNTS });
    const key = frameKey(frame);
    return new Promise<LocalEventDeliveryCounts>((resolve) => {
      const entries = this.pending.get(key);
      if (entries === undefined) this.pending.set(key, [resolve]);
      else entries.push(resolve);
    });
  }

  settle(
    frame: Pick<EventFrame, 'bootId' | 'seq'>,
    counts: LocalEventDeliveryCounts,
  ): void {
    const key = frameKey(frame);
    const entries = this.pending.get(key);
    if (entries === undefined) return;
    const resolve = entries.shift();
    if (entries.length === 0) this.pending.delete(key);
    resolve?.(counts);
  }

  discard(frame: Pick<EventFrame, 'bootId' | 'seq'>): void {
    this.settle(frame, { ...ZERO_COUNTS });
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const entries of this.pending.values()) {
      for (const resolve of entries) resolve({ ...ZERO_COUNTS });
    }
    this.pending.clear();
  }
}

/**
 * Delivery that never leaves the machine.
 *
 * A node that publishes a topic it also reads must not send its own event to a broker and wait for
 * it to come back. Measured by the consumer that reported it: 124 ms from a REMOTE publisher, and
 * **467 ms from the same node as the subscriber** — the local case four times slower than the
 * remote one, precisely because it was not local. Worse than the latency, delivery inside one
 * machine would depend on reaching a machine somewhere else.
 *
 * The shape follows from the ordering question the report raised, and the answer to it: this
 * transport never promised an order BETWEEN consumers — two subscribers on different machines
 * already see an event at different times, and two brokers deliver independently. What it does
 * promise is the order within one producer's stream for one subscriber, and a topic has exactly one
 * producer.
 *
 * So a local delivery is not a second path. It is one more **source** of the same consumer, sitting
 * beside the broker lanes, and the merge that already reconciles two brokers reconciles this too:
 * `MultiHomeEventConsumer` drops anything at or below the sequence it has seen, so whichever copy
 * arrives first wins and the other is discarded as the duplicate it is. Nothing had to learn a new
 * rule for this to be correct.
 */
export class LocalEventLane implements AsyncIterableIterator<EventDelivery> {
  private readonly channel;
  private lastFrame: Pick<EventFrame, 'bootId' | 'seq'> | null = null;
  private pendingFrame: EventFrame | null = null;
  private closed = false;

  private acceptedCount = 0;
  private droppedCount = 0;

  constructor(
    readonly subscriptionId: string,
    private readonly maxBuffered: number,
    private readonly onClose: () => void = () => {},
    private readonly log: (line: string) => void = (line) => wireLogger.error(line),
    private readonly tracker?: LocalDeliveryTracker,
  ) {
    this.channel = createBoundedChannel<EventFrame>({
      policy: 'ordered',
      maxItems: maxBuffered,
      maxBytes: maxBuffered * (MAX_EVENT_BYTES * 2 + 8192),
      sizeOf: eventDeliverySize,
    });
  }

  /** How many frames this lane accepted into its bounded buffer or waiting reader. */
  get accepted(): number {
    return this.acceptedCount;
  }

  /** How many frames this lane discarded because its reader was not keeping up. */
  get dropped(): number {
    return this.droppedCount;
  }

  /**
   * Hand an event to this subscriber.
   *
   * Bounded, and the bound is the point. Every other queue on this path has one — the broker's
   * subscriber queue, the node's per-subscription buffer — and an unbounded one here would grow
   * until the process died whenever a local consumer stops reading without closing. That is the same
   * defect class as a wait with no deadline, wearing the other face: unbounded growth and unbounded
   * waiting are both a state that looks like work.
   *
   * Overflow DISCARDS rather than blocks, and that is safe here for a reason specific to this lane:
   * it is an accelerator, not a source of guarantee. The same event is on its way through the
   * brokers, whose path carries the credit accounting and the explicit gap, and the merge will take
   * whichever copy survives. Blocking instead would push back on the publisher for the benefit of
   * one slow local reader — turning a latency optimisation into a fleet-wide stall.
   *
   * Dropped frames are counted and the first one is announced, because a silent discard is exactly
   * the shape this whole class of defect takes.
   */
  push(frame: EventFrame): LocalLanePushOutcome {
    if (this.closed) return 'closed';
    if (this.channel.offer(frame).outcome === 'refused') {
      this.droppedCount += 1;
      if (this.droppedCount === 1) {
        this.log(
          `[wire] local delivery for '${frame.topic}' is behind: buffer of ${this.maxBuffered} is full, dropping. The broker copy still carries this event.`,
        );
      }
      return 'dropped';
    }
    this.acceptedCount += 1;
    return 'accepted';
  }

  /** Push a frame and return either immediate counts or the downstream tracker settlement promise. */
  deliverFrame(
    frame: EventFrame,
  ):
    | { counts: LocalEventDeliveryCounts; settled: null }
    | { counts: null; settled: Promise<LocalEventDeliveryCounts> } {
    const outcome = this.push(frame);
    if (outcome === 'closed') return { counts: { ...ZERO_COUNTS }, settled: null };
    if (this.tracker === undefined) {
      return {
        counts:
          outcome === 'accepted'
            ? { accepted: 1, dropped: 0 }
            : { accepted: 0, dropped: 1 },
        settled: null,
      };
    }
    if (outcome === 'dropped') {
      return {
        counts: { accepted: 0, dropped: this.tracker.readerCount() },
        settled: null,
      };
    }
    return { counts: null, settled: this.tracker.track(frame) };
  }

  next(): Promise<IteratorResult<EventDelivery>> {
    const pending = this.pendingFrame;
    if (pending !== null) {
      this.pendingFrame = null;
      this.lastFrame = { bootId: pending.bootId, seq: pending.seq };
      return Promise.resolve({ done: false, value: pending });
    }
    return this.channel
      .next()
      .then((next) =>
        next.done
          ? { done: true, value: undefined }
          : { done: false, value: this.deliver(next.value) },
      );
  }

  async return(): Promise<IteratorResult<EventDelivery>> {
    if (!this.closed) {
      this.closed = true;
      this.onClose();
    }
    this.channel.close({ mode: 'discard' });
    this.pendingFrame = null;
    return { done: true, value: undefined };
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<EventDelivery> {
    return this;
  }

  /** Emit a boundary together with the next surviving frame, so queue overflow cannot lose it. */
  private deliver(frame: EventFrame): EventFrame | EventGap {
    const previous = this.lastFrame;
    if (previous !== null && previous.bootId !== frame.bootId) {
      this.pendingFrame = frame;
      return eventGap({
        subscriptionId: this.subscriptionId,
        topic: frame.topic,
        producer: frame.producer,
        bootId: previous.bootId,
        nextBootId: frame.bootId,
        fromSeq: previous.seq,
        toSeq: previous.seq,
        reason: 'boot-change',
      });
    }
    this.lastFrame = { bootId: frame.bootId, seq: frame.seq };
    return frame;
  }
}

/**
 * Which local subscribers are reading which topic.
 *
 * Deliberately a plain registry rather than a broker of its own: it holds no sequence state, no
 * retention and no admission. Every one of those already exists exactly once, on the broker, and a
 * second implementation of them inside the node would be a second source of truth for the hardest
 * part of this transport.
 */
export class LocalEventBus {
  private readonly byTopic = new Map<string, Set<LocalEventLane>>();
  private totalAccepted = 0;
  private totalDropped = 0;

  open(
    topic: string,
    subscriptionId: string,
    maxBuffered: number,
    tracker?: LocalDeliveryTracker,
  ): LocalEventLane {
    const lane: LocalEventLane = new LocalEventLane(
      subscriptionId,
      maxBuffered,
      () => this.close(topic, lane),
      undefined,
      tracker,
    );
    const lanes = this.byTopic.get(topic) ?? new Set<LocalEventLane>();
    lanes.add(lane);
    this.byTopic.set(topic, lanes);
    return lane;
  }

  private close(topic: string, lane: LocalEventLane): void {
    const lanes = this.byTopic.get(topic);
    if (lanes === undefined) return;
    lanes.delete(lane);
    if (lanes.size === 0) this.byTopic.delete(topic);
  }

  /** How many local subscriber lanes this topic currently holds. */
  subscribers(topic: string): number {
    return this.byTopic.get(topic)?.size ?? 0;
  }

  /** Cumulative local subscriber queue delivery outcomes observed across settled publishes. */
  diagnostics(): LocalEventDeliveryCounts {
    return { accepted: this.totalAccepted, dropped: this.totalDropped };
  }

  /** Each subscriber is handed the frame under ITS OWN subscription id, exactly as a broker would
   *  address it — so a consumer cannot tell a local delivery from a remote one, and does not have
   *  to. Remains synchronous so slow local readers never stall publication. */
  publish(frame: Omit<EventFrame, 'subscriptionId'>): LocalPublishReceipt {
    const lanes = this.byTopic.get(frame.topic);
    if (lanes === undefined || lanes.size === 0) {
      return {
        accepted: 0,
        dropped: 0,
        settled: () => Promise.resolve({ ...ZERO_COUNTS }),
      };
    }
    let accepted = 0;
    let dropped = 0;
    const pending: Promise<LocalEventDeliveryCounts>[] = [];
    for (const lane of lanes) {
      const delivery = lane.deliverFrame({
        ...frame,
        subscriptionId: lane.subscriptionId,
      });
      if (delivery.settled === null) {
        accepted += delivery.counts.accepted;
        dropped += delivery.counts.dropped;
        this.totalAccepted += delivery.counts.accepted;
        this.totalDropped += delivery.counts.dropped;
      } else {
        // Accumulate cumulative diagnostics as each shared downstream settles, even when a
        // broker-connected publish returns without awaiting `settled()`.
        pending.push(
          delivery.settled.then((counts) => {
            this.totalAccepted += counts.accepted;
            this.totalDropped += counts.dropped;
            return counts;
          }),
        );
      }
    }
    if (pending.length === 0) {
      const counts = { accepted, dropped };
      return { accepted, dropped, settled: () => Promise.resolve(counts) };
    }
    const allSettled = Promise.all(pending).then((results) => {
      let totalAccepted = accepted;
      let totalDropped = dropped;
      for (const result of results) {
        totalAccepted += result.accepted;
        totalDropped += result.dropped;
      }
      return { accepted: totalAccepted, dropped: totalDropped };
    });
    return { accepted, dropped, settled: () => allSettled };
  }
}
