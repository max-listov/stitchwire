import { afterEach, describe, expect, test } from 'bun:test';
import { createBoundedAdmission } from 'stitchkit/application';
import {
  type EventDeliveryAck,
  EventFrameSchema,
  EventPublishSchema,
  type EventSubscribe,
  EventSubscribeSchema,
  eventGap,
} from '../packages/contracts/src/protocol/event.ts';
import {
  EventDeclareSchema,
  TopicDeclarationSchema,
} from '../packages/contracts/src/protocol/topic.ts';
import {
  createDeliveryChannel,
  type EventDelivery,
} from '../packages/runtime/src/broker/event-delivery-queue.ts';
import { EventRouter } from '../packages/runtime/src/broker/events.ts';
import type { EventConsumer } from '../packages/runtime/src/node/event-consumer.ts';
import { openLaneEventSubscription } from '../packages/runtime/src/node/lane-event-subscription.ts';
import {
  assertDeliveredEvent,
  type EventStand,
  nextFrame,
  startEventStand,
  TOPIC,
} from './event-stand.ts';
import {
  acknowledgeEach,
  brokerConfig,
  brokerHealth,
  HANG_CEILING_MS,
  settle,
  until,
  waitConnected,
} from './support.ts';

const TOKENS = {
  publisher: 'p'.repeat(40),
  alpha: 'a'.repeat(40),
  beta: 'b'.repeat(40),
  gamma: 'g'.repeat(40),
};

const ACCEPTED: EventDeliveryAck = { accepted: true, refusal: 'none', detail: '' };

interface HeldDelivery {
  readonly socketId: string;
  readonly delivery: EventDelivery;
  readonly acknowledge: (ack: EventDeliveryAck) => void;
}

function topicBroker(
  delivery: 'ordered' | 'latest-wins',
  overrides: Record<string, unknown> = {},
) {
  return brokerConfig(TOKENS, {
    topics: {
      'generic.events': {
        producer: 'publisher',
        subscribers: ['alpha', 'beta', 'gamma'],
        delivery,
        maxSubscribers: 4,
        maxEventsPerSecond: 10_000,
        ...overrides,
      },
    },
  });
}

function publishPayload(
  seq: number,
  bootId: string,
  topic = 'generic.events',
  data = `event-${seq}`,
) {
  return EventPublishSchema.parse({
    topic,
    producer: 'publisher',
    bootId,
    seq,
    observedAt: null,
    cursor: `cursor-${seq}`,
    encoding: 'base64',
    data: Buffer.from(data).toString('base64'),
    bytes: Buffer.byteLength(data),
  });
}

function subscribeRequest(
  subscriber: 'alpha' | 'beta' | 'gamma' = 'alpha',
  options: {
    topic?: string;
    maxInFlight?: number;
    resume?: EventSubscribe['resume'];
  } = {},
): EventSubscribe {
  return {
    subscriptionId: crypto.randomUUID(),
    topic: options.topic ?? 'generic.events',
    subscriber,
    resume: options.resume ?? null,
    ...(options.maxInFlight === undefined ? {} : { maxInFlight: options.maxInFlight }),
  };
}

function shape(items: ReadonlyArray<{ readonly delivery: EventDelivery }>): string[] {
  return items.map(({ delivery }) => {
    if (delivery.kind === 'event') return `event:${delivery.value.seq}`;
    if (delivery.kind === 'gap')
      return `gap:${delivery.value.reason}:${delivery.value.fromSeq}..${delivery.value.toSeq}`;
    return `error:${delivery.value.failure}`;
  });
}

describe('ordered event windowed delivery', () => {
  test('ordered subscription with maxInFlight: 8 pipelines up to the window and drains remaining in order', async () => {
    const held: HeldDelivery[] = [];
    const router = new EventRouter(topicBroker('ordered', { queueDepth: 16 }), {
      deliver: (socketId, delivery, acknowledge) =>
        held.push({ socketId, delivery, acknowledge }),
    });
    try {
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 8 }), 'socket-alpha')
          .ok,
      ).toBe(true);
      const boot = crypto.randomUUID();
      for (let seq = 0; seq < 10; seq += 1) {
        expect(
          router.publish('publisher', publishPayload(seq, boot), 'socket-pub').ok,
        ).toBe(true);
      }

      // Window of 8 must dispatch 8 concurrent frames before any ACK arrives, holding 8 and 9 queued.
      expect(await until(() => held.length === 8)).toBe(true);
      await settle();
      expect(held).toHaveLength(8);
      expect(shape(held)).toEqual([
        'event:0',
        'event:1',
        'event:2',
        'event:3',
        'event:4',
        'event:5',
        'event:6',
        'event:7',
      ]);

      // Acknowledging the first two frames admits seq 8 and 9 into the window in exact order.
      held[0]?.acknowledge(ACCEPTED);
      held[1]?.acknowledge(ACCEPTED);
      expect(await until(() => held.length === 10)).toBe(true);
      await settle();
      expect(held).toHaveLength(10);

      for (let index = 2; index < held.length; index += 1)
        held[index]?.acknowledge(ACCEPTED);
      await settle();
      expect(shape(held)).toEqual([
        'event:0',
        'event:1',
        'event:2',
        'event:3',
        'event:4',
        'event:5',
        'event:6',
        'event:7',
        'event:8',
        'event:9',
      ]);
    } finally {
      router.stop();
    }
  });

  test('window is capped by topic queueDepth and defaults to 1 when maxInFlight is omitted', async () => {
    const held: HeldDelivery[] = [];
    const router = new EventRouter(topicBroker('ordered', { queueDepth: 3 }), {
      deliver: (socketId, delivery, acknowledge) =>
        held.push({ socketId, delivery, acknowledge }),
    });
    try {
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 16 }), 'socket-window')
          .ok,
      ).toBe(true);
      expect(router.subscribe(subscribeRequest('beta'), 'socket-default').ok).toBe(true);
      const boot = crypto.randomUUID();
      for (let seq = 0; seq < 3; seq += 1) {
        expect(
          router.publish('publisher', publishPayload(seq, boot), 'socket-pub').ok,
        ).toBe(true);
      }

      const bySocket = (id: string) => held.filter((item) => item.socketId === id);
      expect(
        await until(
          () =>
            bySocket('socket-window').length === 3 &&
            bySocket('socket-default').length === 1,
        ),
      ).toBe(true);
      await settle();
      expect(bySocket('socket-window')).toHaveLength(3);
      expect(bySocket('socket-default')).toHaveLength(1);
    } finally {
      router.stop();
    }
  });

  test('latest-wins ignores maxInFlight: 8, holds strictly one frame in flight, and coalesces bursts', async () => {
    const held: HeldDelivery[] = [];
    const router = new EventRouter(topicBroker('latest-wins', { queueDepth: 16 }), {
      deliver: (socketId, delivery, acknowledge) =>
        held.push({ socketId, delivery, acknowledge }),
    });
    try {
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 8 }), 'socket-alpha')
          .ok,
      ).toBe(true);
      const boot = crypto.randomUUID();

      expect(router.publish('publisher', publishPayload(0, boot), 'socket-pub').ok).toBe(
        true,
      );
      expect(await until(() => held.length === 1)).toBe(true);

      // Burst while seq 0 is unacknowledged must coalesce instead of pipelining.
      for (let seq = 1; seq <= 4; seq += 1) {
        expect(
          router.publish('publisher', publishPayload(seq, boot), 'socket-pub').ok,
        ).toBe(true);
      }
      await settle();
      expect(held).toHaveLength(1);

      // Acknowledging seq 0 releases the coalesced gap alone; seq 4 waits for the gap ACK.
      held[0]?.acknowledge(ACCEPTED);
      expect(await until(() => held.length === 2)).toBe(true);
      await settle();
      expect(held).toHaveLength(2);

      held[1]?.acknowledge(ACCEPTED);
      expect(await until(() => held.length === 3)).toBe(true);
      held[2]?.acknowledge(ACCEPTED);
      await settle();
      expect(shape(held)).toEqual(['event:0', 'gap:latest-wins:1..3', 'event:4']);
    } finally {
      router.stop();
    }
  });

  test('overflow gap from a skipped sequence waits for all in-flight frames and blocks later frames until ACKed', async () => {
    const held: HeldDelivery[] = [];
    const router = new EventRouter(topicBroker('ordered', { queueDepth: 8 }), {
      deliver: (socketId, delivery, acknowledge) =>
        held.push({ socketId, delivery, acknowledge }),
    });
    try {
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 4 }), 'socket-alpha')
          .ok,
      ).toBe(true);
      const boot = crypto.randomUUID();

      expect(router.publish('publisher', publishPayload(0, boot), 'socket-pub').ok).toBe(
        true,
      );
      expect(router.publish('publisher', publishPayload(1, boot), 'socket-pub').ok).toBe(
        true,
      );
      expect(await until(() => held.length === 2)).toBe(true);

      // Skipping seq 2..3 enqueues an overflow gap ahead of seq 4 while 0 and 1 are still in flight.
      expect(router.publish('publisher', publishPayload(4, boot), 'socket-pub').ok).toBe(
        true,
      );
      await settle();
      expect(held).toHaveLength(2);

      // Acknowledging only seq 0 leaves seq 1 in flight, so the deferred gap stays held.
      held[0]?.acknowledge(ACCEPTED);
      await settle();
      expect(held).toHaveLength(2);

      // Acknowledging seq 1 drains the window to 0 and releases the gap alone (blocking seq 4).
      held[1]?.acknowledge(ACCEPTED);
      expect(await until(() => held.length === 3)).toBe(true);
      await settle();
      expect(held).toHaveLength(3);
      expect(shape(held)).toEqual(['event:0', 'event:1', 'gap:overflow:2..3']);

      // Acknowledging the gap releases seq 4.
      held[2]?.acknowledge(ACCEPTED);
      expect(await until(() => held.length === 4)).toBe(true);
      held[3]?.acknowledge(ACCEPTED);
      await settle();
      expect(shape(held)).toEqual(['event:0', 'event:1', 'gap:overflow:2..3', 'event:4']);
    } finally {
      router.stop();
    }
  });

  test('queue-full pending overflow gap waits until every queued frame ahead of it is acknowledged', async () => {
    const held: HeldDelivery[] = [];
    const router = new EventRouter(topicBroker('ordered', { queueDepth: 2 }), {
      deliver: (socketId, delivery, acknowledge) =>
        held.push({ socketId, delivery, acknowledge }),
    });
    try {
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 2 }), 'socket-alpha')
          .ok,
      ).toBe(true);
      const boot = crypto.randomUUID();

      expect(router.publish('publisher', publishPayload(0, boot), 'socket-pub').ok).toBe(
        true,
      );
      expect(router.publish('publisher', publishPayload(1, boot), 'socket-pub').ok).toBe(
        true,
      );
      expect(await until(() => held.length === 2)).toBe(true);

      // 2 and 3 fill the depth-2 queue; 4 and 5 collapse into pendingGap.
      for (let seq = 2; seq <= 5; seq += 1) {
        expect(
          router.publish('publisher', publishPayload(seq, boot), 'socket-pub').ok,
        ).toBe(true);
      }

      held[0]?.acknowledge(ACCEPTED);
      held[1]?.acknowledge(ACCEPTED);
      expect(await until(() => held.length === 4)).toBe(true);
      await settle();
      expect(held).toHaveLength(4);

      // Pending overflow gap must wait until both seq 2 and seq 3 are acknowledged.
      held[2]?.acknowledge(ACCEPTED);
      await settle();
      expect(held).toHaveLength(4);

      held[3]?.acknowledge(ACCEPTED);
      expect(await until(() => held.length === 5)).toBe(true);
      held[4]?.acknowledge(ACCEPTED);
      await settle();
      expect(shape(held)).toEqual([
        'event:0',
        'event:1',
        'event:2',
        'event:3',
        'gap:overflow:4..5',
      ]);
    } finally {
      router.stop();
    }
  });

  test('boot-change barrier holds across in-flight frames, coalesces consecutive restarts, and gates new-boot frames', async () => {
    const held: HeldDelivery[] = [];
    const router = new EventRouter(topicBroker('ordered', { queueDepth: 8 }), {
      deliver: (socketId, delivery, acknowledge) =>
        held.push({ socketId, delivery, acknowledge }),
    });
    try {
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 4 }), 'socket-alpha')
          .ok,
      ).toBe(true);
      const boot1 = crypto.randomUUID();
      const boot2 = crypto.randomUUID();
      const boot3 = crypto.randomUUID();

      expect(router.publish('publisher', publishPayload(0, boot1), 'socket-pub').ok).toBe(
        true,
      );
      expect(router.publish('publisher', publishPayload(1, boot1), 'socket-pub').ok).toBe(
        true,
      );
      expect(await until(() => held.length === 2)).toBe(true);

      // First restart while boot1 frames are still in flight: boundary waits behind them.
      expect(
        router.publish('publisher', publishPayload(0, boot2), 'socket-pub-2').ok,
      ).toBe(true);
      await settle();
      expect(held).toHaveLength(2);

      // Second restart before boot1 frames ACK: boundary coalesces to boot1 -> boot3.
      expect(
        router.publish('publisher', publishPayload(0, boot3), 'socket-pub-3').ok,
      ).toBe(true);
      expect(
        router.publish('publisher', publishPayload(1, boot3), 'socket-pub-3').ok,
      ).toBe(true);
      await settle();
      expect(held).toHaveLength(2);

      held[0]?.acknowledge(ACCEPTED);
      await settle();
      expect(held).toHaveLength(2);

      held[1]?.acknowledge(ACCEPTED);
      expect(await until(() => held.length === 3)).toBe(true);
      await settle();
      expect(held).toHaveLength(3);
      expect(held[2]?.delivery).toMatchObject({
        kind: 'gap',
        value: {
          reason: 'boot-change',
          bootId: boot1,
          fromSeq: 1,
          toSeq: 1,
          nextBootId: boot3,
        },
      });

      // Acknowledging the boot-change barrier lets both boot3 frames pipeline concurrently.
      held[2]?.acknowledge(ACCEPTED);
      expect(await until(() => held.length === 5)).toBe(true);
      expect(held.slice(3).map(({ delivery }) => delivery)).toMatchObject([
        { kind: 'event', value: { bootId: boot3, seq: 0 } },
        { kind: 'event', value: { bootId: boot3, seq: 1 } },
      ]);
      await acknowledgeEach(held.slice(3), 2);
    } finally {
      router.stop();
    }
  });

  test('subscriberIdleMs times out on the oldest stalled frame even when newer frames ACK out of order', async () => {
    const held: HeldDelivery[] = [];
    let autoAckFromSeq: number | null = null;
    let ackedNewer = 0;
    const router = new EventRouter(
      topicBroker('ordered', { queueDepth: 8, subscriberIdleMs: 1_000 }),
      {
        deliver: (socketId, delivery, acknowledge) => {
          held.push({ socketId, delivery, acknowledge });
          if (
            autoAckFromSeq !== null &&
            delivery.kind === 'event' &&
            delivery.value.seq >= autoAckFromSeq
          ) {
            acknowledge(ACCEPTED);
            ackedNewer += 1;
          }
        },
      },
    );
    let pump: ReturnType<typeof setInterval> | undefined;
    try {
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 4 }), 'socket-alpha')
          .ok,
      ).toBe(true);
      const boot = crypto.randomUUID();
      for (let seq = 0; seq < 3; seq += 1) {
        expect(
          router.publish('publisher', publishPayload(seq, boot), 'socket-pub').ok,
        ).toBe(true);
      }
      expect(await until(() => held.length === 3)).toBe(true);

      // Acknowledge newer frames out of order while frame 0 stays stalled; window still admits seq 3.
      held[2]?.acknowledge(ACCEPTED);
      expect(router.publish('publisher', publishPayload(3, boot), 'socket-pub').ok).toBe(
        true,
      );
      expect(await until(() => held.length === 4)).toBe(true);
      held[1]?.acknowledge(ACCEPTED);
      held[3]?.acknowledge(ACCEPTED);

      // Keep publishing and immediately ACKing fresh frames every 150 ms (< subscriberIdleMs: 1_000)
      // while frame 0 stays unacknowledged: if non-oldest ACKs reset the idle timer, the timeout
      // would never fire before the wait ceiling.
      let nextSeq = 4;
      autoAckFromSeq = nextSeq;
      pump = setInterval(() => {
        if (router.status().subscriptions === 0) return;
        router.publish('publisher', publishPayload(nextSeq, boot), 'socket-pub');
        nextSeq += 1;
      }, 150);

      // Frame 0 remains unacknowledged, so its idle deadline still terminates the subscription.
      expect(
        await until(
          () =>
            held.some((item) => item.delivery.kind === 'error') &&
            router.status().subscriptions === 0,
        ),
      ).toBe(true);
      expect(ackedNewer).toBeGreaterThan(0);
      expect(held.find((item) => item.delivery.kind === 'error')?.delivery).toMatchObject(
        {
          kind: 'error',
          value: { failure: 'timeout' },
        },
      );
    } finally {
      if (pump !== undefined) clearInterval(pump);
      router.stop();
    }
  });

  test('acknowledging the oldest frame re-arms subscriberIdleMs for the next unacknowledged frame', async () => {
    const held: HeldDelivery[] = [];
    const router = new EventRouter(
      topicBroker('ordered', { queueDepth: 8, subscriberIdleMs: 1_000 }),
      {
        deliver: (socketId, delivery, acknowledge) =>
          held.push({ socketId, delivery, acknowledge }),
      },
    );
    try {
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 4 }), 'socket-alpha')
          .ok,
      ).toBe(true);
      const boot = crypto.randomUUID();
      expect(router.publish('publisher', publishPayload(0, boot), 'socket-pub').ok).toBe(
        true,
      );
      expect(router.publish('publisher', publishPayload(1, boot), 'socket-pub').ok).toBe(
        true,
      );
      expect(await until(() => held.length === 2)).toBe(true);

      // Acknowledge frame 0 so frame 1 becomes the oldest unacknowledged frame and drives the timer.
      held[0]?.acknowledge(ACCEPTED);
      expect(
        await until(
          () =>
            held.some((item) => item.delivery.kind === 'error') &&
            router.status().subscriptions === 0,
        ),
      ).toBe(true);
      expect(held.find((item) => item.delivery.kind === 'error')?.delivery).toMatchObject(
        {
          kind: 'error',
          value: { failure: 'timeout' },
        },
      );
    } finally {
      router.stop();
    }
  });

  test('byTopic index stays consistent across subscribe, publish, reauthorize, withdraw, unsubscribe, and disconnect', async () => {
    const delivered: Array<{ socketId: string; delivery: EventDelivery }> = [];
    const config = brokerConfig(TOKENS, {
      topicNamespaces: {
        'owner.': {
          producer: 'publisher',
          subscribers: ['alpha', 'beta', 'gamma'],
          maxTopics: 4,
        },
      },
    });
    const router = new EventRouter(config, {
      deliver: (socketId, delivery, acknowledge) => {
        delivered.push({ socketId, delivery });
        acknowledge(ACCEPTED);
      },
    });
    try {
      const declare = (topics: Record<string, unknown>) =>
        router.declare(
          'publisher',
          EventDeclareSchema.parse({ producer: 'publisher', topics }),
        );

      expect(
        declare({
          'owner.a': {
            delivery: 'ordered',
            subscribers: ['alpha', 'beta', 'gamma'],
            maxSubscribers: 4,
          },
          'owner.b': {
            delivery: 'ordered',
            subscribers: ['alpha', 'beta'],
            maxSubscribers: 4,
          },
          'owner.c': { delivery: 'ordered', subscribers: ['alpha'], maxSubscribers: 1 },
        }).accepted,
      ).toEqual(['owner.a', 'owner.b', 'owner.c']);

      const subAlphaA = subscribeRequest('alpha', { topic: 'owner.a', maxInFlight: 4 });
      const subBetaA = subscribeRequest('beta', { topic: 'owner.a', maxInFlight: 4 });
      const subGammaA = subscribeRequest('gamma', { topic: 'owner.a', maxInFlight: 4 });
      const subAlphaB = subscribeRequest('alpha', { topic: 'owner.b', maxInFlight: 4 });
      const subBetaB = subscribeRequest('beta', { topic: 'owner.b', maxInFlight: 4 });
      const subAlphaC = subscribeRequest('alpha', { topic: 'owner.c', maxInFlight: 4 });

      for (const [req, sock] of [
        [subAlphaA, 'sock-alpha-a'],
        [subBetaA, 'sock-beta-a'],
        [subGammaA, 'sock-gamma-a'],
        [subAlphaB, 'sock-alpha-b'],
        [subBetaB, 'sock-beta-b'],
        [subAlphaC, 'sock-alpha-c'],
      ] as const) {
        expect(router.subscribe(req, sock).ok).toBe(true);
      }

      const topicCounts = () =>
        Object.fromEntries(
          router.topics(Date.now()).map((flow) => [flow.topic, flow.subscribers]),
        );
      expect(topicCounts()).toEqual({ 'owner.a': 3, 'owner.b': 2, 'owner.c': 1 });

      // Publish on owner.a reaches only owner.a subscribers.
      const boot = crypto.randomUUID();
      expect(
        router.publish('publisher', publishPayload(0, boot, 'owner.a'), 'sock-pub').ok,
      ).toBe(true);
      expect(await until(() => delivered.length === 3)).toBe(true);
      expect(delivered.map((entry) => entry.socketId).sort()).toEqual([
        'sock-alpha-a',
        'sock-beta-a',
        'sock-gamma-a',
      ]);

      // Reauthorize owner.a to keep only beta: removing alpha and gamma in one pass must not skip
      // siblings in the topic Set, and beta must keep receiving post-reauthorization publishes.
      delivered.length = 0;
      expect(
        declare({
          'owner.a': { delivery: 'ordered', subscribers: ['beta'], maxSubscribers: 4 },
          'owner.b': {
            delivery: 'ordered',
            subscribers: ['alpha', 'beta'],
            maxSubscribers: 4,
          },
          'owner.c': { delivery: 'ordered', subscribers: ['alpha'], maxSubscribers: 1 },
        }).accepted,
      ).toEqual(['owner.a', 'owner.b', 'owner.c']);

      expect(delivered.map((entry) => [entry.socketId, entry.delivery.kind])).toEqual([
        ['sock-alpha-a', 'error'],
        ['sock-gamma-a', 'error'],
      ]);
      expect(topicCounts()).toEqual({ 'owner.a': 1, 'owner.b': 2, 'owner.c': 1 });

      delivered.length = 0;
      expect(
        router.publish('publisher', publishPayload(1, boot, 'owner.a'), 'sock-pub').ok,
      ).toBe(true);
      expect(await until(() => delivered.length === 1)).toBe(true);
      expect(delivered[0]).toMatchObject({
        socketId: 'sock-beta-a',
        delivery: { kind: 'event', value: { seq: 1 } },
      });

      // Withdraw owner.b removes every subscriber on owner.b without affecting owner.a or owner.c.
      delivered.length = 0;
      expect(
        declare({
          'owner.a': { delivery: 'ordered', subscribers: ['beta'], maxSubscribers: 4 },
          'owner.c': { delivery: 'ordered', subscribers: ['alpha'], maxSubscribers: 1 },
        }).accepted,
      ).toEqual(['owner.a', 'owner.c']);
      expect(delivered.map((entry) => entry.socketId).sort()).toEqual([
        'sock-alpha-b',
        'sock-beta-b',
      ]);
      expect(topicCounts()).toEqual({ 'owner.a': 1, 'owner.c': 1 });

      // Unsubscribe clears owner.c from byTopic so re-subscribing under maxSubscribers: 1 succeeds.
      expect(
        router.unsubscribe('sock-alpha-c', 'alpha', {
          subscriptionId: subAlphaC.subscriptionId,
          topic: 'owner.c',
          subscriber: 'alpha',
          reason: 'done',
        }).ok,
      ).toBe(true);
      expect(topicCounts()).toEqual({ 'owner.a': 1, 'owner.c': 0 });
      expect(
        router.subscribe(
          subscribeRequest('alpha', { topic: 'owner.c' }),
          'sock-alpha-c-2',
        ).ok,
      ).toBe(true);
      expect(topicCounts()).toEqual({ 'owner.a': 1, 'owner.c': 1 });

      // Disconnect clears both remaining subscriptions from byTopic; subsequent publishes deliver nothing.
      router.disconnect('sock-beta-a', 'beta');
      router.disconnect('sock-alpha-c-2', 'alpha');
      expect(topicCounts()).toEqual({ 'owner.a': 0, 'owner.c': 0 });
      expect(router.status().subscriptions).toBe(0);

      delivered.length = 0;
      expect(
        router.publish('publisher', publishPayload(2, boot, 'owner.a'), 'sock-pub').ok,
      ).toBe(true);
      await settle();
      expect(delivered).toEqual([]);
    } finally {
      router.stop();
    }
  });

  test('synchronous sink.deliver throw terminates subscription cleanly without leaking slots or spinning', async () => {
    const errors: EventDelivery[] = [];
    let throwOnError = false;
    let deliverCalls = 0;
    const router = new EventRouter(
      topicBroker('ordered', { queueDepth: 4, maxSubscribers: 1 }),
      {
        deliver: (_socketId, delivery) => {
          deliverCalls += 1;
          if (delivery.kind === 'event')
            throw new Error('synthetic sink dispatch failure');
          if (throwOnError) throw new Error('synthetic sink error delivery failure');
          errors.push(delivery);
        },
      },
    );
    try {
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 4 }), 'socket-alpha-1')
          .ok,
      ).toBe(true);
      const boot = crypto.randomUUID();
      expect(router.publish('publisher', publishPayload(0, boot), 'socket-pub').ok).toBe(
        true,
      );

      expect(await until(() => router.status().subscriptions === 0)).toBe(true);
      await settle();
      expect(errors).toMatchObject([
        {
          kind: 'error',
          value: { failure: 'transport', detail: 'event delivery dispatch failed' },
        },
      ]);
      expect(deliverCalls).toBe(2);

      // Even when error notification also throws synchronously, state and slot are still cleaned up.
      throwOnError = true;
      deliverCalls = 0;
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 4 }), 'socket-alpha-2')
          .ok,
      ).toBe(true);
      expect(router.publish('publisher', publishPayload(1, boot), 'socket-pub').ok).toBe(
        true,
      );
      expect(await until(() => router.status().subscriptions === 0)).toBe(true);
      await settle();
      expect(deliverCalls).toBe(2);
      expect(
        router.subscribe(subscribeRequest('alpha', { maxInFlight: 4 }), 'socket-alpha-3')
          .ok,
      ).toBe(true);
    } finally {
      router.stop();
    }
  });
});

describe('subscribe window contract, lane advertisement, and delivery queue byte accounting', () => {
  test('EventSubscribeSchema validates optional maxInFlight bounds', () => {
    const base = {
      subscriptionId: crypto.randomUUID(),
      topic: 'generic.events',
      subscriber: 'alpha',
      resume: null,
    };
    expect(EventSubscribeSchema.safeParse(base).success).toBe(true);
    expect(EventSubscribeSchema.safeParse({ ...base, maxInFlight: 1 }).success).toBe(
      true,
    );
    expect(EventSubscribeSchema.safeParse({ ...base, maxInFlight: 64 }).success).toBe(
      true,
    );
    expect(EventSubscribeSchema.safeParse({ ...base, maxInFlight: 0 }).success).toBe(
      false,
    );
    expect(EventSubscribeSchema.safeParse({ ...base, maxInFlight: 65 }).success).toBe(
      false,
    );
    expect(EventSubscribeSchema.safeParse({ ...base, maxInFlight: 1.5 }).success).toBe(
      false,
    );
  });

  test('openLaneEventSubscription advertises min(32, max(1, floor(maxBuffered / 2)))', async () => {
    const cases: Array<[number, number]> = [
      [1, 1],
      [2, 1],
      [4, 2],
      [10, 5],
      [64, 32],
      [256, 32],
    ];
    for (const [maxBuffered, expectedWindow] of cases) {
      const consumers = new Map<string, EventConsumer>();
      const slots = createBoundedAdmission({ policy: { global: { maxConcurrent: 1 } } });
      let sent: EventSubscribe | undefined;
      const consumer = openLaneEventSubscription(
        {
          nodeId: 'alpha',
          allowance: { topics: ['generic.events'], namespaces: [] },
          maxBuffered,
        },
        consumers,
        slots,
        {
          subscribe(request, acknowledge) {
            sent = request;
            acknowledge({
              ok: true,
              failure: 'none',
              refusal: 'none',
              retryAfterMs: null,
              transportCause: null,
              detail: '',
            });
            return true;
          },
          unsubscribe(_request, acknowledge) {
            acknowledge();
            return true;
          },
        },
        { topic: 'generic.events', resume: null, lifecycle: false },
      );
      expect(sent?.maxInFlight).toBe(expectedWindow);
      await consumer.return();
    }
  });

  test('createDeliveryChannel accounts exact UTF-8 envelope bytes without JSON.stringify', () => {
    const topic = TopicDeclarationSchema.parse({
      producer: 'publisher',
      subscribers: ['alpha'],
      delivery: 'ordered',
      queueDepth: 4,
    });
    const boot = crypto.randomUUID();
    const subId = crypto.randomUUID();
    const deliveries: EventDelivery[] = [
      {
        kind: 'event',
        value: EventFrameSchema.parse({
          ...publishPayload(0, boot, 'generic.events', 'payload-with-unicode-🦎'),
          subscriptionId: subId,
        }),
      },
      {
        kind: 'gap',
        value: eventGap({
          subscriptionId: subId,
          topic: 'generic.events',
          producer: 'publisher',
          bootId: boot,
          fromSeq: 1,
          toSeq: 3,
          reason: 'overflow',
        }),
      },
      {
        kind: 'error',
        value: {
          subscriptionId: subId,
          topic: 'generic.events',
          from: 'broker',
          failure: 'timeout',
          refusal: 'none',
          retryAfterMs: null,
          transportCause: null,
          detail: 'subscriber delivery acknowledgement timed out',
        },
      },
    ];
    for (const delivery of deliveries) {
      const channel = createDeliveryChannel(topic);
      expect(channel.offer(delivery).outcome).toBe('queued');
      expect(channel.getSnapshot().queuedBytes).toBe(
        Buffer.byteLength(JSON.stringify(delivery)),
      );
      channel.close({ mode: 'discard' });
    }
  });
});

describe('windowed delivery through a real broker and subscriber agent', () => {
  let stand: EventStand | undefined;
  afterEach(async () => {
    await stand?.stop();
    stand = undefined;
  });

  test('delivers ordered bursts cleanly to both default-buffer and small-buffer reader agents', async () => {
    const activeStand = await startEventStand(['wide', 'tight']);
    stand = activeStand;
    activeStand.describe(['wide', 'tight'], {
      queueDepth: 64,
      maxEventsPerSecond: 10_000,
    });
    expect(await activeStand.declared('')).toBe(true);

    const wide = activeStand.reader('wide', { maxEventBufferedPerSubscription: 64 });
    // Small buffer advertises maxInFlight: 1 so burst deliveries never exceed local capacity headroom.
    const tight = activeStand.reader('tight', { maxEventBufferedPerSubscription: 2 });
    await waitConnected(wide, tight);

    const wideFeed = wide.subscribeEvents({ topic: TOPIC, resume: null });
    const tightFeed = tight.subscribeEvents({ topic: TOPIC, resume: null });
    expect(
      await until(
        async () => (await brokerHealth(activeStand.port)).events.subscriptions === 2,
      ),
    ).toBe(true);

    const boot = crypto.randomUUID();
    const total = 20;
    const readsWide = (async () => {
      for (let seq = 0; seq < total; seq += 1) {
        assertDeliveredEvent(await nextFrame(wideFeed, HANG_CEILING_MS), {
          topic: TOPIC,
          bootId: boot,
          seq,
          data: `event-${seq}`,
        });
      }
    })();
    const readsTight = (async () => {
      for (let seq = 0; seq < total; seq += 1) {
        assertDeliveredEvent(await nextFrame(tightFeed, HANG_CEILING_MS), {
          topic: TOPIC,
          bootId: boot,
          seq,
          data: `event-${seq}`,
        });
      }
    })();

    for (let seq = 0; seq < total; seq += 1) {
      expect((await activeStand.publish(boot, seq)).ok).toBe(true);
    }

    await Promise.all([readsWide, readsTight]);
    await wideFeed.return?.();
    await tightFeed.return?.();
  }, 60_000);
});
