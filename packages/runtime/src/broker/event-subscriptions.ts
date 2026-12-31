import {
  type BoundedOperationLease,
  createBoundedAdmission,
} from 'stitchkit/application';
import type {
  EventAck,
  EventDeliveryAck,
  EventError,
  EventFrame,
  EventPublish,
  EventResume,
  EventSubscribe,
  EventUnsubscribe,
} from '../../../contracts/src/protocol/event.ts';
import {
  acceptedEventAck,
  rejectedEventAck,
} from '../../../contracts/src/protocol/event.ts';
import {
  capacityRefusal,
  policyRefusal,
  type Refused,
  requestRefusal,
  transportFailure,
  unclassifiedFailure,
} from '../../../contracts/src/protocol/failure.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import type { TopicDeclaration } from '../../../contracts/src/protocol/topic.ts';
import type { BrokerConfig } from '../config/broker.ts';
import { wireLogger } from '../logger.ts';
import { AdmissionMinutes } from './admission-minutes.ts';
import {
  buildEventGap,
  canDispatchDelivery,
  createDeliveryChannel,
  deliveryWindowSize,
  type EventDelivery,
  enqueueFrame,
  pushDelivery,
  type SubscriptionQueueState,
  seedSubscriptionResume,
  transitionBoot,
} from './event-delivery-queue.ts';
import type { AnnouncedBoot, ResumePoint } from './event-topic-state.ts';

export type { EventDelivery } from './event-delivery-queue.ts';

export interface EventSink {
  deliver(
    socketId: string,
    delivery: EventDelivery,
    acknowledge: (ack: EventDeliveryAck) => void,
  ): void;
}

interface InFlightDelivery {
  /** Monotonic timestamp (`performance.now()`) when the delivery was handed to the sink. */
  sentAt: number;
}

interface SubscriptionState extends SubscriptionQueueState {
  lease: BoundedOperationLease;
  socketId: string;
  /**
   * Unacknowledged deliveries keyed by monotonic per-subscription id. Map iteration order is FIFO,
   * so the first entry is always the oldest unacknowledged frame driving `state.timer`.
   */
  inFlight: Map<number, InFlightDelivery>;
  /** Monotonic per-subscription counter assigning ids to `inFlight` entries. */
  nextDeliveryId: number;
  /**
   * True while an unacknowledged `gap` frame is in `inFlight`. Gaps act as strict barriers: no
   * following frame is dispatched until the gap itself is acknowledged.
   */
  gapInFlight: boolean;
  /** True while a microtask drain is queued for this subscription (coalesces synchronous bursts). */
  drainScheduled: boolean;
  /** True while `drain()` holds the single-reader loop on `state.delivery`. */
  draining: boolean;
  /** Single `subscriberIdleMs` deadline timer armed for the oldest entry in `inFlight`. */
  timer: ReturnType<typeof setTimeout> | null;
}

/** Owns subscription admission, replay, queues and acknowledgement lifetimes. */
export class EventSubscriptions {
  private readonly states = new Map<string, SubscriptionState>();
  /** Topic-keyed index of live subscriptions for O(1) lookup on publish, boot change, and policy updates. */
  private readonly byTopic = new Map<string, Set<SubscriptionState>>();
  private readonly admission;
  private readonly recentAdmissions = new AdmissionMinutes();
  private accepted = 0;

  constructor(
    config: BrokerConfig,
    private readonly sink: EventSink,
  ) {
    // Every node that may ever hold a subscription here: readers of fleet topics and readers a
    // namespace admits alike, since an owner's topic can appear after this is built.
    const identities = new Set([
      ...config.nodes.map((node) => node.id),
      ...Object.values(config.topics).flatMap((topic) => topic.subscribers),
      ...Object.values(config.topicNamespaces).flatMap((grant) => grant.subscribers),
    ]);
    this.admission = createBoundedAdmission({
      policy: {
        global: { maxConcurrent: config.admission.maxEventSubscriptionsTotal },
        perKey: {
          maxConcurrent: config.admission.maxEventSubscriptionsTotal,
          maxKeys: Math.max(1, identities.size),
          rate: {
            limit: config.admission.maxEventSubscribesPerMinute,
            intervalMs: 60_000,
          },
        },
      },
    });
  }

  subscribe(
    request: EventSubscribe,
    socketId: string,
    topic: TopicDeclaration,
  ): EventAck {
    if (this.states.has(request.subscriptionId))
      return rejectedEventAck(
        requestRefusal('subscription id is already active', 'rejected'),
      );
    const holders = this.subscribersOf(request.topic);
    if (!holders.has(request.subscriber) && holders.size >= topic.maxSubscribers)
      return rejectedEventAck(
        capacityRefusal(
          `topic subscriber limit reached (${holders.size}/${topic.maxSubscribers}: ${[...holders].sort().join(', ')})`,
        ),
      );
    const admitted = this.admission.acquire(request.subscriber);
    if (admitted.outcome === 'refused')
      return rejectedEventAck(
        capacityRefusal(
          admitted.reason === 'key-rate'
            ? 'node subscription rate limit reached'
            : 'broker event subscription limit reached',
          admitted.retryAfterMs ?? null,
        ),
      );
    const state: SubscriptionState = {
      lease: admitted.lease,
      request,
      socketId,
      topic,
      delivery: createDeliveryChannel(topic),
      latestSeq: null,
      queuedGap: null,
      deferredGap: null,
      pendingGap: null,
      pendingBootChange: null,
      announcedBoot: null,
      announcedSeq: 0,
      inFlight: new Map(),
      nextDeliveryId: 0,
      gapInFlight: false,
      drainScheduled: false,
      draining: false,
      timer: null,
    };
    this.states.set(request.subscriptionId, state);
    let bucket = this.byTopic.get(request.topic);
    if (bucket === undefined) {
      bucket = new Set();
      this.byTopic.set(request.topic, bucket);
    }
    bucket.add(state);
    this.accepted += 1;
    this.recentAdmissions.record(Date.now());
    return acceptedEventAck();
  }

  seedResume(
    subscriptionId: string,
    resume: EventResume | null,
    sequence: ResumePoint | undefined,
  ): void {
    const state = this.states.get(subscriptionId);
    if (state === undefined) return;
    if (seedSubscriptionResume(state, resume, sequence)) this.schedule(state);
  }

  publish(event: EventPublish, skipped: { fromSeq: number; toSeq: number } | null): void {
    const subscribers = this.byTopic.get(event.topic);
    if (subscribers === undefined) return;
    for (const state of subscribers) {
      const frame: EventFrame = {
        ...event,
        subscriptionId: state.request.subscriptionId,
      };
      if (state.announcedBoot !== null && state.announcedBoot !== event.bootId) {
        transitionBoot(
          state,
          event.producer,
          state.announcedBoot,
          state.announcedSeq,
          event.bootId,
        );
      } else if (skipped !== null && state.topic.delivery !== 'latest-wins') {
        pushDelivery(state, {
          kind: 'gap',
          value: buildEventGap(
            state,
            event.bootId,
            skipped.fromSeq,
            skipped.toSeq,
            'overflow',
          ),
        });
      }
      state.announcedBoot = event.bootId;
      state.announcedSeq = Math.max(state.announcedSeq, event.seq);
      enqueueFrame(state, frame);
      this.schedule(state);
    }
  }

  onBootChange(
    topicName: string,
    producer: NodeId,
    previous: AnnouncedBoot,
    nextBootId: string,
  ): void {
    const subscribers = this.byTopic.get(topicName);
    if (subscribers === undefined) return;
    for (const state of subscribers) {
      transitionBoot(
        state,
        producer,
        previous.bootId,
        Math.max(0, previous.nextSeq - 1),
        nextBootId,
      );
      this.schedule(state);
    }
  }

  /**
   * The producer no longer declares these topics: their subscribers are told the producer is gone,
   * the answer a subscriber to a not-yet-declared topic gets, so it waits and asks again instead of
   * holding a slot on a name nobody publishes.
   */
  withdraw(topics: readonly string[]): void {
    for (const topic of topics) {
      const subscribers = this.byTopic.get(topic);
      if (subscribers === undefined) continue;
      // Snapshot because `terminate -> remove` deletes from the topic's set while iterating.
      for (const state of [...subscribers]) {
        this.terminate(
          state,
          transportFailure(
            'target-offline',
            `topic '${state.request.topic}' was withdrawn by its producer`,
          ),
        );
      }
    }
  }

  /**
   * The producer declared this topic again under another declaration. A subscriber its allowlist no
   * longer names loses the subscription with the refusal a new subscribe would get; the others keep
   * theirs and are held to the new declaration from now on.
   *
   * A queue is built for the delivery mode and the depth and byte size it was given and cannot be
   * resized in place. A subscription whose queue the new declaration outgrows (another delivery
   * mode, a deeper queue, larger events) is ended like a withdrawn topic, so its subscriber asks
   * again and resumes into a queue of the right shape; narrowing needs no new queue.
   */
  reauthorize(topicName: string, declaration: TopicDeclaration): void {
    const subscribers = this.byTopic.get(topicName);
    if (subscribers === undefined) return;
    // Snapshot because `terminate -> remove` deletes from the topic's set while iterating.
    for (const state of [...subscribers]) {
      if (!declaration.subscribers.includes(state.request.subscriber)) {
        this.terminate(state, policyRefusal('subscriber is outside the topic allowlist'));
        continue;
      }
      const built = state.topic;
      state.topic = declaration;
      if (
        declaration.delivery !== built.delivery ||
        declaration.queueDepth > built.queueDepth ||
        declaration.maxEventBytes > built.maxEventBytes
      )
        this.terminate(
          state,
          transportFailure(
            'target-offline',
            `topic '${topicName}' was redeclared with another queue shape`,
          ),
        );
    }
  }

  /**
   * Re-checks every live subscription after an in-place broker configuration update.
   *
   * Topics removed from policy and subscribers whose allowlist or capability disappeared terminate
   * immediately with `policyRefusal` (`denied`). Unaffected subscriptions keep their open socket
   * and cursor without reconnecting unless the topic's queue shape outgrew its current channel.
   */
  reauthorizeAll(
    resolve: (topicName: string) => TopicDeclaration | undefined,
    canSubscribe: (subscriber: NodeId, declaration: TopicDeclaration) => Refused | null,
  ): void {
    for (const [topicName, subscribers] of [...this.byTopic.entries()]) {
      const declaration = resolve(topicName);
      if (declaration === undefined) {
        for (const state of [...subscribers]) {
          this.terminate(
            state,
            policyRefusal(`topic '${topicName}' is no longer authorized`),
          );
        }
        continue;
      }
      for (const state of [...subscribers]) {
        const refusal = canSubscribe(state.request.subscriber, declaration);
        if (refusal !== null) {
          this.terminate(state, refusal);
          continue;
        }
        const built = state.topic;
        state.topic = declaration;
        if (
          declaration.delivery !== built.delivery ||
          declaration.queueDepth > built.queueDepth ||
          declaration.maxEventBytes > built.maxEventBytes
        ) {
          this.terminate(
            state,
            transportFailure(
              'target-offline',
              `topic '${topicName}' was redeclared with another queue shape`,
            ),
          );
        }
      }
    }
  }

  unsubscribe(socketId: string, nodeId: NodeId, request: EventUnsubscribe): EventAck {
    const state = this.states.get(request.subscriptionId);
    if (state === undefined)
      return rejectedEventAck(unclassifiedFailure('rejected', 'unknown subscription'));
    if (
      state.socketId !== socketId ||
      state.request.subscriber !== nodeId ||
      request.subscriber !== nodeId ||
      request.topic !== state.request.topic
    )
      return rejectedEventAck(
        unclassifiedFailure(
          'rejected',
          'only the authenticated subscriber connection may close this subscription',
        ),
      );
    this.remove(state);
    return acceptedEventAck();
  }

  disconnect(socketId: string): void {
    for (const state of [...this.states.values()]) {
      if (state.socketId === socketId) this.remove(state);
    }
  }

  stop(): void {
    this.admission.stopAdmission();
    for (const state of [...this.states.values()])
      this.terminate(state, unclassifiedFailure('transport', 'broker shutdown'));
  }

  status(): { subscriptions: number; accepted: number } {
    return { subscriptions: this.states.size, accepted: this.accepted };
  }

  countTopic(topic: string): number {
    return this.subscribersOf(topic).size;
  }

  admissions(minutes: number, now: number): { count: number; windowMs: number } {
    return this.recentAdmissions.within(minutes, now);
  }

  /** A state that was removed, or replaced under its id, must not act any more. */
  private live(state: SubscriptionState): boolean {
    return this.states.get(state.request.subscriptionId) === state;
  }

  private schedule(state: SubscriptionState): void {
    if (!this.live(state) || state.drainScheduled || state.draining) return;
    state.drainScheduled = true;
    // Defer via microtask so synchronous publish bursts coalesce before draining, synchronous
    // mock sinks cannot recurse back into `drain`, and pipelined frames avoid per-frame timer ticks.
    queueMicrotask(() => void this.drain(state));
  }

  private async drain(state: SubscriptionState): Promise<void> {
    state.drainScheduled = false;
    if (!this.live(state) || state.draining) return;
    state.draining = true;
    try {
      while (this.live(state)) {
        // An unacknowledged gap holds an exclusive barrier so subsequent frames wait for its ACK.
        if (state.gapInFlight) break;
        let delivery: EventDelivery | undefined;
        if (state.pendingBootChange !== null) {
          // Hold boot-change boundaries until all prior deliveries are acknowledged.
          if (state.inFlight.size > 0) break;
          delivery = { kind: 'gap', value: state.pendingBootChange };
          state.pendingBootChange = null;
        } else if (state.deferredGap !== null) {
          // Hold a previously dequeued gap until all prior deliveries are acknowledged.
          if (state.inFlight.size > 0) break;
          delivery = { kind: 'gap', value: state.deferredGap };
          state.deferredGap = null;
        } else if (state.topic.delivery === 'latest-wins') {
          if (state.inFlight.size >= 1) break;
          if (state.pendingGap !== null) {
            delivery = { kind: 'gap', value: state.pendingGap };
            state.pendingGap = null;
          } else if (state.delivery.getSnapshot().queuedItems > 0) {
            state.latestSeq = null;
            const taken = await this.takeCurrent(state);
            if (taken.kind === 'stopped') return;
            if (taken.kind === 'replaced') continue;
            delivery = taken.value;
          }
        } else {
          if (state.inFlight.size >= deliveryWindowSize(state)) break;
          if (state.delivery.getSnapshot().queuedItems > 0) {
            const taken = await this.takeCurrent(state);
            if (taken.kind === 'stopped') return;
            if (taken.kind === 'replaced') continue;
            delivery = taken.value;
            if (delivery?.kind === 'gap' && delivery.value === state.queuedGap)
              state.queuedGap = null;
            if (delivery?.kind === 'gap' && state.inFlight.size > 0) {
              // Stash the dequeued gap so it waits for all prior in-flight frames without being lost.
              state.deferredGap = delivery.value;
              break;
            }
          } else if (state.pendingGap !== null) {
            // Overflow gaps wait for all earlier queued and in-flight frames to be acknowledged.
            if (state.inFlight.size > 0) break;
            delivery = { kind: 'gap', value: state.pendingGap };
            state.pendingGap = null;
          }
        }
        if (delivery === undefined) break;
        this.dispatch(state, delivery);
      }
    } catch (error) {
      wireLogger.error('[wire] event delivery drain failed', {
        subscriptionId: state.request.subscriptionId,
        topic: state.request.topic,
        error: String(error),
      });
      this.terminate(
        state,
        unclassifiedFailure('transport', 'event delivery dispatch failed'),
      );
    } finally {
      state.draining = false;
      if (this.live(state) && canDispatchDelivery(state)) this.schedule(state);
    }
  }

  private dispatch(state: SubscriptionState, delivery: EventDelivery): void {
    const deliveryId = state.nextDeliveryId;
    state.nextDeliveryId += 1;
    const isGap = delivery.kind === 'gap';
    state.inFlight.set(deliveryId, { sentAt: performance.now() });
    if (isGap) state.gapInFlight = true;
    // Arm the single idle timer when this frame becomes the oldest unacknowledged delivery.
    if (state.timer === null) this.armOldestTimer(state);

    this.sink.deliver(state.socketId, delivery, (ack) => {
      if (!state.inFlight.has(deliveryId) || !this.live(state)) return;
      const wasOldest = state.inFlight.keys().next().value === deliveryId;
      state.inFlight.delete(deliveryId);
      if (isGap) state.gapInFlight = false;
      if (!ack.accepted) {
        this.terminate(
          state,
          ack.refusal === 'capacity'
            ? capacityRefusal(`subscriber rejected delivery: ${ack.detail}`)
            : unclassifiedFailure(
                'denied',
                `subscriber rejected delivery: ${ack.detail}`,
              ),
        );
        return;
      }
      if (wasOldest) this.armOldestTimer(state);
      this.schedule(state);
    });
  }

  /**
   * Arm the single `subscriberIdleMs` deadline for the oldest unacknowledged entry in `inFlight`.
   * Map order is FIFO, so the first entry is always the oldest in O(1); clearing and re-arming when
   * it leaves ensures a newer ACK can never mask an older stalled frame.
   */
  private armOldestTimer(state: SubscriptionState): void {
    if (state.timer !== null) {
      clearTimeout(state.timer);
      state.timer = null;
    }
    const oldest = state.inFlight.values().next().value;
    if (oldest === undefined) return;
    // Clamp remaining budget to at least 1 ms so an already-elapsed frame fires on the next tick.
    const remainingMs = Math.max(
      1,
      Math.ceil(state.topic.subscriberIdleMs - (performance.now() - oldest.sentAt)),
    );
    state.timer = setTimeout(() => {
      state.timer = null;
      if (!this.live(state) || state.inFlight.size === 0) return;
      this.terminate(
        state,
        unclassifiedFailure('timeout', 'subscriber delivery acknowledgement timed out'),
      );
    }, remainingMs);
  }

  private async takeCurrent(
    state: SubscriptionState,
  ): Promise<
    | { kind: 'stopped' }
    | { kind: 'replaced' }
    | { kind: 'item'; value: EventDelivery | undefined }
  > {
    const channel = state.delivery;
    const next = await channel.next();
    if (!this.live(state)) return { kind: 'stopped' };
    if (channel !== state.delivery) return { kind: 'replaced' };
    return { kind: 'item', value: next.done ? undefined : next.value };
  }

  private terminate(state: SubscriptionState, refused: Refused): void {
    if (!this.live(state)) return;
    const error: EventError = {
      subscriptionId: state.request.subscriptionId,
      topic: state.request.topic,
      from: 'broker',
      ...refused,
    };
    try {
      this.sink.deliver(state.socketId, { kind: 'error', value: error }, () => {});
    } catch (deliveryError) {
      wireLogger.error('[wire] event error delivery failed during termination', {
        subscriptionId: state.request.subscriptionId,
        topic: state.request.topic,
        error: String(deliveryError),
      });
    } finally {
      this.remove(state);
    }
  }

  private remove(state: SubscriptionState): void {
    const subscriptionId = state.request.subscriptionId;
    if (!this.live(state)) return;
    this.states.delete(subscriptionId);
    const bucket = this.byTopic.get(state.request.topic);
    if (bucket !== undefined) {
      bucket.delete(state);
      if (bucket.size === 0) this.byTopic.delete(state.request.topic);
    }
    if (state.timer !== null) {
      clearTimeout(state.timer);
      state.timer = null;
    }
    state.inFlight.clear();
    state.gapInFlight = false;
    state.deferredGap = null;
    state.delivery.close({ mode: 'discard' });
    state.lease.release();
  }

  private subscribersOf(topic: string): Set<NodeId> {
    const nodes = new Set<NodeId>();
    const subscribers = this.byTopic.get(topic);
    if (subscribers !== undefined) {
      for (const state of subscribers) nodes.add(state.request.subscriber);
    }
    return nodes;
  }
}
