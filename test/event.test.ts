import { describe, expect, test } from 'bun:test';
import { MAX_EVENT_BYTES } from '../packages/contracts/src/protocol/bounds.ts';
import {
  EventPublishSchema,
  type EventSubscribe,
} from '../packages/contracts/src/protocol/event.ts';
import { EventRouter, type EventSink } from '../packages/runtime/src/broker/events.ts';
import { brokerConfig, delivered, until } from './support.ts';

const TOKEN_P = 'u'.repeat(40);
const TOKEN_S = 'v'.repeat(40);
const TOKEN_D = 'w'.repeat(40);
const BOOT = crypto.randomUUID();

const TOKENS = { publisher: TOKEN_P, subscriber: TOKEN_S, observer: TOKEN_D };

function topicBroker(
  delivery: 'latest-wins' | 'ordered',
  overrides: Record<string, unknown> = {},
) {
  return brokerConfig(TOKENS, {
    topics: {
      'generic.events': {
        producer: 'publisher',
        subscribers: ['subscriber', 'observer'],
        delivery,
        maxSubscribers: 2,
        ...overrides,
      },
    },
  });
}

function publish(seq: number, bootId = BOOT, data = `event-${seq}`) {
  const bytes = Buffer.byteLength(data);
  return EventPublishSchema.parse({
    topic: 'generic.events',
    producer: 'publisher',
    bootId,
    seq,
    observedAt: null,
    cursor: `opaque-${seq}`,
    encoding: 'base64',
    data: Buffer.from(data).toString('base64'),
    bytes,
  });
}

function subscription(
  subscriber: 'subscriber' | 'observer' = 'subscriber',
  resume: EventSubscribe['resume'] = null,
): EventSubscribe {
  return {
    subscriptionId: crypto.randomUUID(),
    topic: 'generic.events',
    subscriber,
    resume,
  };
}

describe('bounded event router', () => {
  test('rejects producer spoof, replayed sequence and invalid boot continuation', () => {
    const sink: EventSink = {
      deliver: (_socket, _delivery, ack) =>
        ack({ accepted: true, refusal: 'none', detail: '' }),
    };
    const router = new EventRouter(topicBroker('ordered'), sink);
    expect(router.publish('observer', publish(0), 'observer-socket').ok).toBe(false);
    expect(router.publish('publisher', publish(0), 'publisher-socket').ok).toBe(true);
    expect(router.publish('publisher', publish(0), 'publisher-socket').detail).toContain(
      'expected sequence 1',
    );
    // This used to assert `.ok === false`: a jump forward counted as a violation. That pinned a defect
    // — because of it a single rate refusal killed the topic forever, since the publisher moved ahead
    // and never rewound. A gap is a loss, which the transport announces as a gap; the violation remains
    // only a repeat of an already accepted number, checked above.
    expect(router.publish('publisher', publish(2), 'publisher-socket').ok).toBe(true);
    expect(
      router.publish('publisher', publish(1, crypto.randomUUID()), 'publisher-socket')
        .detail,
    ).toContain('sequence 0');
    expect(
      router.publish('publisher', publish(0, crypto.randomUUID()), 'publisher-socket').ok,
    ).toBe(true);
  });

  test('latest-wins coalesces a synchronous burst and emits the exact skipped range', async () => {
    const deliveries: Array<Parameters<EventSink['deliver']>[1]> = [];
    const sink: EventSink = {
      deliver: (_socket, delivery, ack) => {
        deliveries.push(delivery);
        ack({ accepted: true, refusal: 'none', detail: '' });
      },
    };
    const router = new EventRouter(topicBroker('latest-wins'), sink);
    const request = subscription();
    router.subscribe(request, 'subscriber-socket');
    router.publish('publisher', publish(0), 'publisher-socket');
    router.publish('publisher', publish(1), 'publisher-socket');
    router.publish('publisher', publish(2), 'publisher-socket');
    router.publish('publisher', publish(3), 'publisher-socket');
    await delivered(deliveries, 2);
    expect(deliveries.map((item) => item.kind)).toEqual(['gap', 'event']);
    const gap = deliveries[0];
    const event = deliveries[1];
    expect(gap?.kind === 'gap' && [gap.value.fromSeq, gap.value.toSeq]).toEqual([0, 2]);
    expect(event?.kind === 'event' && event.value.seq).toBe(3);
  });

  test('ordered overflow preserves queued order then reports dropped sequence as a gap', async () => {
    const deliveries: Array<Parameters<EventSink['deliver']>[1]> = [];
    const sink: EventSink = {
      deliver: (_socket, delivery, ack) => {
        deliveries.push(delivery);
        ack({ accepted: true, refusal: 'none', detail: '' });
      },
    };
    const router = new EventRouter(topicBroker('ordered', { queueDepth: 2 }), sink);
    router.subscribe(subscription(), 'subscriber-socket');
    router.publish('publisher', publish(0), 'publisher-socket');
    router.publish('publisher', publish(1), 'publisher-socket');
    router.publish('publisher', publish(2), 'publisher-socket');
    router.publish('publisher', publish(3), 'publisher-socket');
    await delivered(deliveries, 3);
    expect(deliveries.map((item) => item.kind)).toEqual(['event', 'event', 'gap']);
    const sequences = deliveries
      .filter((item) => item.kind === 'event')
      .map((item) => (item.kind === 'event' ? item.value.seq : -1));
    expect(sequences).toEqual([0, 1]);
    const gap = deliveries.at(-1);
    expect(gap?.kind === 'gap' && [gap.value.fromSeq, gap.value.toSeq]).toEqual([2, 3]);
  });

  test('producer boot change emits provenance gap before the new boot sequence', async () => {
    const deliveries: Array<Parameters<EventSink['deliver']>[1]> = [];
    const sink: EventSink = {
      deliver: (_socket, delivery, ack) => {
        deliveries.push(delivery);
        ack({ accepted: true, refusal: 'none', detail: '' });
      },
    };
    const router = new EventRouter(topicBroker('ordered'), sink);
    router.subscribe(subscription(), 'subscriber-socket');
    router.publish('publisher', publish(0), 'publisher-socket');
    await delivered(deliveries, 1);
    const nextBoot = crypto.randomUUID();
    router.publish('publisher', publish(0, nextBoot), 'replacement-socket');
    await delivered(deliveries, 3);
    expect(deliveries.map((item) => item.kind)).toEqual(['event', 'gap', 'event']);
    const gap = deliveries[1];
    const event = deliveries[2];
    expect(gap?.kind === 'gap' && gap.value.reason).toBe('boot-change');
    expect(event?.kind === 'event' && [event.value.bootId, event.value.seq]).toEqual([
      nextBoot,
      0,
    ]);
  });

  test('a slow subscriber times out without delaying or deleting a fast subscriber', async () => {
    const fast: Array<Parameters<EventSink['deliver']>[1]> = [];
    const slow: Array<Parameters<EventSink['deliver']>[1]> = [];
    const sink: EventSink = {
      deliver: (socket, delivery, ack) => {
        if (socket === 'slow') {
          slow.push(delivery);
          return;
        }
        fast.push(delivery);
        ack({ accepted: true, refusal: 'none', detail: '' });
      },
    };
    const router = new EventRouter(
      topicBroker('ordered', { subscriberIdleMs: 1_000 }),
      sink,
    );
    router.subscribe(subscription('subscriber'), 'fast');
    router.subscribe(subscription('observer'), 'slow');
    router.publish('publisher', publish(0), 'publisher-socket');
    expect(
      await until(
        () =>
          fast.some((item) => item.kind === 'event') &&
          slow.some((item) => item.kind === 'event'),
      ),
    ).toBe(true);
    // The slow subscriber never acknowledges; its idle bound ends it and only it.
    expect(
      await until(
        () =>
          slow.some((item) => item.kind === 'error') &&
          router.status().subscriptions === 1,
      ),
    ).toBe(true);
    expect(fast.some((item) => item.kind === 'error')).toBe(false);
  });

  test('rate, bytes, subscriber count and disconnect state are bounded', () => {
    const sink: EventSink = {
      deliver: (_socket, _delivery, ack) =>
        ack({ accepted: true, refusal: 'none', detail: '' }),
    };
    const router = new EventRouter(
      topicBroker('ordered', { maxEventsPerSecond: 1, maxSubscribers: 1 }),
      sink,
    );
    expect(router.subscribe(subscription(), 'one').ok).toBe(true);
    expect(router.subscribe(subscription('observer'), 'two').ok).toBe(false);
    expect(router.publish('publisher', publish(0), 'publisher-socket').ok).toBe(true);
    expect(router.publish('publisher', publish(1), 'publisher-socket').failure).toBe(
      'denied',
    );
    expect(
      router.publish(
        'publisher',
        publish(1, BOOT, 'x'.repeat(64 * 1024 + 1)),
        'publisher-socket',
      ).failure,
    ).toBe('denied');
    router.disconnect('one', 'subscriber');
    expect(router.status().subscriptions).toBe(0);
    router.disconnect('publisher-socket', 'publisher');
    expect(router.status().topics).toBe(0);
    expect(() =>
      EventPublishSchema.parse({
        ...publish(0),
        data: Buffer.alloc(MAX_EVENT_BYTES + 1).toString('base64'),
        bytes: MAX_EVENT_BYTES + 1,
      }),
    ).toThrow();
  });

  test('publisher disconnect leaves subscribers alone and only marks the producer away', async () => {
    const deliveries: Array<Parameters<EventSink['deliver']>[1]> = [];
    const sink: EventSink = {
      deliver: (_socket, delivery, ack) => {
        deliveries.push(delivery);
        ack({ accepted: true, refusal: 'none', detail: '' });
      },
    };
    const router = new EventRouter(topicBroker('ordered'), sink);
    router.subscribe(subscription(), 'subscriber-socket');
    router.publish('publisher', publish(0), 'publisher-socket');
    await delivered(deliveries, 1);
    router.disconnect('publisher-socket', 'publisher');
    // This assertion used to read `subscriptions: 0` and to require an error delivery — it pinned
    // the defect itself. A producer stepping out is not a failure of anyone's subscription: the
    // subscriber stays, hears nothing while the topic is silent, and is told `boot-change` if the
    // producer comes back on a new epoch. `accepted` is a lifetime count and deliberately survives,
    // and `topics` counts producers that are live, which this one no longer is.
    expect(router.status()).toEqual({ subscriptions: 1, accepted: 1, topics: 0 });
    expect(deliveries.some((item) => item.kind === 'error')).toBe(false);
  });

  test('config rejects unknown topic participants and topic registry overflow', () => {
    expect(() =>
      brokerConfig(
        { publisher: TOKEN_P },
        {
          topics: {
            invalid: {
              producer: 'publisher',
              subscribers: ['missing'],
              delivery: 'ordered',
            },
          },
        },
      ),
    ).toThrow();
    expect(() =>
      brokerConfig(
        { publisher: TOKEN_P, subscriber: TOKEN_S },
        {
          admission: { maxTopics: 1 },
          topics: {
            one: {
              producer: 'publisher',
              subscribers: ['subscriber'],
              delivery: 'ordered',
            },
            two: {
              producer: 'publisher',
              subscribers: ['subscriber'],
              delivery: 'latest-wins',
            },
          },
        },
      ),
    ).toThrow();
  });
});

describe('topic flow observability', () => {
  test('health preserves declared publication obligation and marks absent policy unknown', () => {
    const sink: EventSink = {
      deliver: (_socket, _delivery, ack) =>
        ack({ accepted: true, refusal: 'none', detail: '' }),
    };
    const modes: Array<'periodic' | 'on-change'> = ['periodic', 'on-change'];
    for (const publicationMode of modes) {
      const router = new EventRouter(topicBroker('ordered', { publicationMode }), sink);
      expect(router.topics(Date.now())[0]?.publicationMode).toBe(publicationMode);
    }
    expect(
      new EventRouter(topicBroker('latest-wins'), sink).topics(Date.now())[0]
        ?.publicationMode,
    ).toBe('unknown');
  });

  test('a topic that has never published is distinguishable from one that fell silent', () => {
    const sink: EventSink = {
      deliver: (_socket, _delivery, ack) =>
        ack({ accepted: true, refusal: 'none', detail: '' }),
    };
    const router = new EventRouter(topicBroker('ordered'), sink);

    const before = router.topics(Date.now());
    expect(before).toHaveLength(1);
    // Never published: there is no age to report, and reporting 0 would read as "just arrived".
    expect(before[0]?.sinceLastPublishMs).toBeNull();
    expect(before[0]?.publisherLive).toBe(false);
    expect(before[0]?.producer).toBe('publisher');
    expect(before[0]?.rejectedPublishes).toBe(0);
    expect(before[0]?.cadence).toEqual({ count: 0, windowMs: 0 });
    expect(before[0]?.sinceLastRejectionMs).toBeNull();

    const beforePublish = Date.now();
    expect(router.publish('publisher', publish(0), 'socket-p').ok).toBe(true);
    const afterPublish = Date.now();
    // `lastAcceptedAt` is captured inside `publish`, so `0 <= age <= afterPublish - beforePublish`
    // holds regardless of process pauses, and advancing `observedAt` shifts the age by the exact delta.
    const after = router.topics(afterPublish);
    expect(after[0]?.publisherLive).toBe(true);
    expect(after[0]?.cadence.count).toBe(1);
    const ageAtPublish = after[0]?.sinceLastPublishMs;
    expect(ageAtPublish).not.toBeNull();
    expect(ageAtPublish ?? -1).toBeGreaterThanOrEqual(0);
    expect(ageAtPublish ?? Number.POSITIVE_INFINITY).toBeLessThanOrEqual(
      afterPublish - beforePublish,
    );
    expect(router.topics(afterPublish + 5_000)[0]?.sinceLastPublishMs).toBe(
      (ageAtPublish ?? -1) + 5_000,
    );
  });

  test('a refused publish does not pretend the topic is still flowing', () => {
    const sink: EventSink = {
      deliver: (_socket, _delivery, ack) =>
        ack({ accepted: true, refusal: 'none', detail: '' }),
    };
    const router = new EventRouter(
      topicBroker('ordered', { maxEventsPerSecond: 1 }),
      sink,
    );
    const beforePublish = Date.now();
    expect(router.publish('publisher', publish(0), 'socket-p').ok).toBe(true);
    const afterPublish = Date.now();
    const acceptedAtPublish = router.topics(afterPublish)[0]?.sinceLastPublishMs;
    expect(acceptedAtPublish).not.toBeNull();
    expect(acceptedAtPublish ?? -1).toBeGreaterThanOrEqual(0);
    expect(acceptedAtPublish ?? Number.POSITIVE_INFINITY).toBeLessThanOrEqual(
      afterPublish - beforePublish,
    );

    // Rate-refused: the broker said no, so nothing arrived and the topic's publish clock must keep running.
    const beforeRefusal = Date.now();
    const refused = router.publish('publisher', publish(1), 'socket-p');
    const afterRefusalCall = Date.now();
    expect(refused.refusal).toBe('capacity');

    // Bracket the refusal timestamp and derive `observedAt` from it rather than a wall-clock window,
    // so the publish age and rejection age obey exact arithmetic even across a process pause.
    const atRefusal = router.topics(afterRefusalCall)[0];
    const expectedPublishAgeAtRefusal =
      (acceptedAtPublish ?? -1) + (afterRefusalCall - afterPublish);
    expect(atRefusal?.sinceLastPublishMs).toBe(expectedPublishAgeAtRefusal);
    const rejectionAgeAtRefusal = atRefusal?.sinceLastRejectionMs;
    expect(rejectionAgeAtRefusal).not.toBeNull();
    expect(rejectionAgeAtRefusal ?? -1).toBeGreaterThanOrEqual(0);
    expect(rejectionAgeAtRefusal ?? Number.POSITIVE_INFINITY).toBeLessThanOrEqual(
      afterRefusalCall - beforeRefusal,
    );

    const observedAt = afterRefusalCall + 5_000;
    const afterRefusal = router.topics(observedAt)[0];
    expect(afterRefusal?.sinceLastPublishMs).toBe(expectedPublishAgeAtRefusal + 5_000);
    expect(afterRefusal?.rejectedPublishes).toBe(1);
    expect(afterRefusal?.cadence.count).toBe(1);
    expect(afterRefusal?.sinceLastRejectionMs).toBe(
      (rejectionAgeAtRefusal ?? -1) + 5_000,
    );
  });

  test('declared ceilings are published, so a client need not discover them by being refused', () => {
    const sink: EventSink = {
      deliver: (_socket, _delivery, ack) =>
        ack({ accepted: true, refusal: 'none', detail: '' }),
    };
    const router = new EventRouter(
      topicBroker('ordered', {
        maxSubscribers: 2,
        maxEventsPerSecond: 7,
        maxEventBytes: 4_096,
      }),
      sink,
    );
    const limits = router.topics(Date.now())[0]?.limits;
    expect(limits?.maxSubscribers).toBe(2);
    expect(limits?.maxEventsPerSecond).toBe(7);
    expect(limits?.maxEventBytes).toBe(4_096);

    router.subscribe(subscription('subscriber'), 'socket-a');
    expect(router.topics(Date.now())[0]?.subscribers).toBe(1);
  });
});

describe('subscription rate ceiling', () => {
  const sink: EventSink = {
    deliver: (_socket, _delivery, ack) =>
      ack({ accepted: true, refusal: 'none', detail: '' }),
  };

  function rateLimitedConfig(maxEventSubscribesPerMinute: number) {
    return brokerConfig(TOKENS, {
      admission: { maxEventSubscribesPerMinute },
      topics: {
        'generic.events': {
          producer: 'publisher',
          subscribers: ['subscriber', 'observer'],
          delivery: 'ordered',
          maxSubscribers: 64,
        },
      },
    });
  }

  test('a node opening subscriptions too fast is told capacity, with when to come back', () => {
    const router = new EventRouter(rateLimitedConfig(2), sink);
    expect(router.subscribe(subscription(), 'a').ok).toBe(true);
    expect(router.subscribe(subscription(), 'b').ok).toBe(true);

    const refused = router.subscribe(subscription(), 'c');
    expect(refused.ok).toBe(false);
    // Busy, not forbidden: the caller may come back, and it is told when. `denied` would send it
    // to its config to look for a policy that is not the problem.
    expect(refused.refusal).toBe('capacity');
    expect(refused.retryAfterMs ?? 0).toBeGreaterThan(0);
    expect(refused.retryAfterMs ?? 0).toBeLessThanOrEqual(60_000);
  });

  test('the window is per node, so one loop cannot lock out the rest of the fleet', () => {
    const router = new EventRouter(rateLimitedConfig(1), sink);
    expect(router.subscribe(subscription('subscriber'), 'a').ok).toBe(true);
    expect(router.subscribe(subscription('subscriber'), 'b').ok).toBe(false);
    expect(router.subscribe(subscription('observer'), 'c').ok).toBe(true);
  });

  test('a refused attempt does not consume the budget it was refused by', () => {
    // Policy first, rate last: a node subscribing to a topic it may not read would otherwise spend
    // its own minute on attempts that never had a chance, and then be told `capacity` for what is
    // a permission problem.
    const router = new EventRouter(rateLimitedConfig(2), sink);
    const outsider = { ...subscription('subscriber'), subscriber: 'publisher' as const };
    expect(router.subscribe(outsider, 'a').refusal).toBe('policy');
    expect(router.subscribe(outsider, 'b').refusal).toBe('policy');
    expect(router.subscribe(subscription('subscriber'), 'c').ok).toBe(true);
  });

  test('lifetime admissions are counted beside live ones, which is what makes churn readable', () => {
    const router = new EventRouter(rateLimitedConfig(600), sink);
    for (let index = 0; index < 5; index += 1) {
      const request = subscription();
      router.subscribe(request, `socket-${index}`);
      router.unsubscribe(`socket-${index}`, 'subscriber', {
        subscriptionId: request.subscriptionId,
        topic: request.topic,
        subscriber: 'subscriber',
        reason: 'done',
      });
    }
    // Five admitted, none live. Without the lifetime count that is indistinguishable from a broker
    // nobody ever subscribed to, and a consumer in a loop looks exactly like an idle fleet.
    expect(router.status()).toEqual({ subscriptions: 0, accepted: 5, topics: 0 });
  });
});

describe('a subscriber slot belongs to the node, not to the session', () => {
  const sink: EventSink = {
    deliver: (_socket, _delivery, ack) =>
      ack({ accepted: true, refusal: 'none', detail: '' }),
  };

  test('a node reconnecting is not refused by its own previous session', () => {
    // The failure this replaces, measured live: 7461 `capacity` refusals in one journal generation.
    // A consumer restarting opens before the old session finishes closing — which is not a race
    // anyone can remove — so the node collided with itself and was told to retry into the same wall.
    const router = new EventRouter(topicBroker('ordered', { maxSubscribers: 1 }), sink);
    expect(router.subscribe(subscription('subscriber'), 'old-socket').ok).toBe(true);
    expect(router.subscribe(subscription('subscriber'), 'new-socket').ok).toBe(true);
    // Two sessions, one machine, one slot.
    expect(router.topics(Date.now())[0]?.subscribers).toBe(1);
  });

  test('a different node over the ceiling is still refused, and told who holds it', () => {
    const router = new EventRouter(topicBroker('ordered', { maxSubscribers: 1 }), sink);
    expect(router.subscribe(subscription('subscriber'), 'a').ok).toBe(true);
    const refused = router.subscribe(subscription('observer'), 'b');
    expect(refused.refusal).toBe('capacity');
    // `capacity` alone is a symptom; the holder is the repair.
    expect(refused.detail).toContain('subscriber');
    expect(refused.detail).toContain('1/1');
  });

  test('the slot is released as soon as the connection drops, not on an idle timer', () => {
    const router = new EventRouter(topicBroker('ordered', { maxSubscribers: 1 }), sink);
    expect(router.subscribe(subscription('subscriber'), 'gone').ok).toBe(true);
    router.disconnect('gone', 'subscriber');
    expect(router.topics(Date.now())[0]?.subscribers).toBe(0);
    // And the freed slot is immediately usable by a different node.
    expect(router.subscribe(subscription('observer'), 'next').ok).toBe(true);
  });

  test("closing one of a node's two sessions leaves the node holding its slot", () => {
    const router = new EventRouter(topicBroker('ordered', { maxSubscribers: 1 }), sink);
    const first = subscription('subscriber');
    expect(router.subscribe(first, 'a').ok).toBe(true);
    expect(router.subscribe(subscription('subscriber'), 'b').ok).toBe(true);
    expect(
      router.unsubscribe('b', 'subscriber', {
        subscriptionId: first.subscriptionId,
        topic: first.topic,
        subscriber: 'subscriber',
        reason: 'another socket cannot close the first session',
      }).ok,
    ).toBe(false);
    expect(
      router.unsubscribe('a', 'subscriber', {
        subscriptionId: first.subscriptionId,
        topic: first.topic,
        subscriber: 'subscriber',
        reason: 'the old consumer finally closed',
      }).ok,
    ).toBe(true);
    // Still one machine reading, so the ceiling still sees exactly one.
    expect(router.topics(Date.now())[0]?.subscribers).toBe(1);
    expect(router.subscribe(subscription('observer'), 'c').refusal).toBe('capacity');
  });
});
