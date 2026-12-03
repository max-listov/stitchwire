import { type BoundedChannel, createBoundedChannel } from 'stitchkit/application';
import type {
  EventError,
  EventFrame,
  EventGap,
  EventResume,
  EventSubscribe,
} from '../../../contracts/src/protocol/event.ts';
import { eventGap } from '../../../contracts/src/protocol/event.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import type { TopicDeclaration } from '../../../contracts/src/protocol/topic.ts';
import { eventDeliverySize } from '../event-delivery-size.ts';
import type { ResumePoint } from './event-topic-state.ts';

export type EventDelivery =
  | { kind: 'event'; value: EventFrame }
  | { kind: 'gap'; value: EventGap }
  | { kind: 'error'; value: EventError };

/** Per-subscription delivery queue and boot-boundary state owned by the broker event plane. */
export interface SubscriptionQueueState {
  request: EventSubscribe;
  topic: TopicDeclaration;
  delivery: BoundedChannel<EventDelivery>;
  latestSeq: number | null;
  queuedGap: EventGap | null;
  pendingGap: EventGap | null;
  /**
   * Dedicated slot for a `boot-change` marker in `latest-wins` mode. Drained strictly before
   * `pendingGap` and `delivery` so a synchronous burst of publishes on the new boot calling
   * `mergeGap` can never overwrite the boundary that authorizes the new epoch.
   */
  pendingBootChange: EventGap | null;
  /**
   * Last producer boot announced to this subscriber (from a resume cursor, resume seed, boot
   * transition, or delivered publication). Null on a fresh live subscription until it sees a boot.
   */
  announcedBoot: string | null;
  /**
   * High-water sequence of `announcedBoot` known for this subscriber, used as the boundary anchor
   * when an empty or lagging broker receives a replacement boot's first event on publish.
   */
  announcedSeq: number;
}

export function createDeliveryChannel(topic: TopicDeclaration): BoundedChannel<EventDelivery> {
  return createBoundedChannel<EventDelivery>({
    policy: topic.delivery === 'latest-wins' ? 'latest' : 'ordered',
    maxItems: topic.queueDepth + 1,
    maxBytes: (topic.queueDepth + 1) * (topic.maxEventBytes * 2 + 8192),
    sizeOf: (delivery) =>
      Buffer.byteLength(JSON.stringify({ kind: delivery.kind, value: null })) -
      4 +
      eventDeliverySize(delivery.value),
  });
}

export function buildEventGap(
  state: Pick<SubscriptionQueueState, 'request' | 'topic'>,
  bootId: string,
  fromSeq: number,
  toSeq: number,
  reason: EventGap['reason'],
  nextBootId?: string,
): EventGap {
  return eventGap({
    subscriptionId: state.request.subscriptionId,
    topic: state.request.topic,
    producer: state.topic.producer,
    bootId,
    fromSeq,
    toSeq,
    reason,
    ...(nextBootId === undefined ? {} : { nextBootId }),
  });
}

export function pushDelivery(
  state: SubscriptionQueueState,
  delivery: { kind: 'event'; value: EventFrame } | { kind: 'gap'; value: EventGap },
): void {
  if (state.topic.delivery === 'latest-wins') {
    if (delivery.kind === 'gap') {
      if (delivery.value.reason === 'boot-change') state.pendingBootChange = delivery.value;
      else state.pendingGap = delivery.value;
    } else {
      state.delivery.offer(delivery);
      state.latestSeq = delivery.value.seq;
    }
    return;
  }
  state.delivery.offer(delivery);
  if (delivery.kind === 'gap') state.queuedGap = delivery.value;
}

export function mergeGap(
  state: SubscriptionQueueState,
  fromSeq: number,
  toSeq: number,
  reason: EventGap['reason'],
  bootId: string,
): void {
  if (toSeq < fromSeq) return;
  const previous = state.pendingGap;
  state.pendingGap =
    previous?.bootId === bootId
      ? eventGap({
          ...previous,
          fromSeq: Math.min(previous.fromSeq, fromSeq),
          toSeq: Math.max(previous.toSeq, toSeq),
        })
      : buildEventGap(state, bootId, fromSeq, toSeq, reason);
}

export function enqueueFrame(state: SubscriptionQueueState, frame: EventFrame): void {
  if (state.topic.delivery === 'latest-wins') {
    if (state.latestSeq !== null)
      mergeGap(state, state.latestSeq, frame.seq - 1, 'latest-wins', frame.bootId);
    state.delivery.offer({ kind: 'event', value: frame });
    state.latestSeq = frame.seq;
  } else if (state.pendingGap !== null) {
    mergeGap(state, frame.seq, frame.seq, 'overflow', frame.bootId);
  } else {
    const eventCount = state.delivery.getSnapshot().queuedItems - (state.queuedGap === null ? 0 : 1);
    if (eventCount >= state.topic.queueDepth) mergeGap(state, frame.seq, frame.seq, 'overflow', frame.bootId);
    else state.delivery.offer({ kind: 'event', value: frame });
  }
}

/**
 * Reset a subscription's queue across a producer boot transition and queue the coalesced boundary.
 *
 * Used both when the topic itself switches epochs (`onBootChange`) and when an empty broker first
 * receives a different boot than a resuming subscriber's cursor (`publish`). Resetting the channel
 * on the empty-broker path also discards any un-drained `resume` gap from the old boot so a
 * `queueDepth === 1` topic never drops the first new-boot event behind two queued gaps.
 */
export function transitionBoot(
  state: SubscriptionQueueState,
  producer: NodeId,
  fromBootId: string,
  fromSeq: number,
  nextBootId: string,
): void {
  const oldBoundary =
    state.pendingBootChange ?? (state.queuedGap?.reason === 'boot-change' ? state.queuedGap : null);
  state.delivery.close({ mode: 'discard' });
  state.delivery = createDeliveryChannel(state.topic);
  state.queuedGap = null;
  // An overflow left over from the old boot goes with it: kept, it would turn the new boot's
  // events into overflow gaps until the queue next emptied.
  state.pendingGap = null;
  state.pendingBootChange = null;
  state.latestSeq = null;
  state.announcedBoot = nextBootId;
  state.announcedSeq = 0;
  const gap = eventGap({
    subscriptionId: state.request.subscriptionId,
    topic: state.request.topic,
    producer,
    bootId: oldBoundary?.bootId ?? fromBootId,
    fromSeq: oldBoundary?.fromSeq ?? fromSeq,
    toSeq: oldBoundary?.toSeq ?? fromSeq,
    reason: 'boot-change',
    nextBootId,
  });
  if (state.topic.delivery === 'ordered') pushDelivery(state, { kind: 'gap', value: gap });
  else state.pendingBootChange = gap;
}

/** Seed per-subscription boot tracking and replay/gap state from a resume cursor; returns true if anything was queued. */
export function seedSubscriptionResume(
  state: SubscriptionQueueState,
  resume: EventResume | null,
  sequence: ResumePoint | undefined,
): boolean {
  if (resume === null) return false;
  if (sequence === undefined) {
    // Empty broker: anchor this subscriber to its claimed boot so if the first event the broker
    // later sees belongs to a replacement boot, publish() emits the boot-change boundary.
    state.announcedBoot = resume.bootId;
    state.announcedSeq = resume.afterSeq;
    pushDelivery(state, {
      kind: 'gap',
      value: buildEventGap(state, resume.bootId, resume.afterSeq, resume.afterSeq, 'resume'),
    });
    return true;
  }
  if (sequence.bootId !== resume.bootId) {
    // The broker already moved to a newer boot: emit the boundary now and advance announcedBoot
    // so the next publication on sequence.bootId never emits a duplicate boot-change.
    state.announcedBoot = sequence.bootId;
    state.announcedSeq = Math.max(0, sequence.nextSeq - 1);
    pushDelivery(state, {
      kind: 'gap',
      value: buildEventGap(
        state,
        resume.bootId,
        resume.afterSeq,
        resume.afterSeq,
        'boot-change',
        sequence.bootId,
      ),
    });
    return true;
  }
  state.announcedBoot = resume.bootId;
  state.announcedSeq = Math.max(resume.afterSeq, Math.max(0, sequence.nextSeq - 1));
  const missingFrom = resume.afterSeq + 1;
  if (missingFrom >= sequence.nextSeq) return false;
  const replay = sequence.retained
    .filter((held) => held.publish.seq >= missingFrom)
    .slice(-state.topic.queueDepth);
  const firstReplaySeq = replay[0]?.publish.seq ?? sequence.nextSeq;
  if (firstReplaySeq > missingFrom)
    pushDelivery(state, {
      kind: 'gap',
      value: buildEventGap(
        state,
        resume.bootId,
        missingFrom,
        firstReplaySeq - 1,
        state.topic.retain.maxBytes === 0 ? 'resume' : 'retention',
      ),
    });
  for (const held of replay)
    pushDelivery(state, {
      kind: 'event',
      value: { ...held.publish, subscriptionId: state.request.subscriptionId },
    });
  return true;
}
