/**
 * A publish on the same machine as its subscriber must not go abroad first.
 *
 * Reported by the consumer that noticed it, with the two numbers that made it a defect rather than
 * an architectural opinion: 124 ms from a genuinely remote publisher, **467 ms from the same node**
 * as the subscriber. Four times slower for being closer, because the local case was not local at
 * all — and, worse than the latency, delivery inside one machine depended on reaching a machine in
 * another country.
 *
 * The ordering question the report raised is answered by the shape rather than by a caveat: local
 * delivery is one more SOURCE of the same consumer, so the merge that already reconciles two
 * brokers reconciles this too.
 */

import { afterAll, beforeAll, expect, test } from 'bun:test';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import {
  LocalEventDeliverySchema,
  LocalEventPublishResultSchema,
} from '../packages/contracts/src/door/results.ts';
import { EventAckSchema } from '../packages/contracts/src/protocol/event.ts';
import { createWireClient } from '../packages/local-client/src/client.ts';
import {
  PublishResultSchema,
  StatusResultSchema,
} from '../packages/local-client/src/contracts.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { AgentHandle } from '../packages/runtime/src/node/agent-contract.ts';
import { fieldsOf, seqOf } from './narrow.ts';
import { brokerConfig, freePort, waitConnected } from './support.ts';

const PORT = freePort();
const DEAD_PORT = freePort();
const TOKEN = 'd'.repeat(40);
const BOOT = crypto.randomUUID();
const root = mkdtempSync(join(tmpdir(), 'stitchwire-local-delivery-'));

let broker: Awaited<ReturnType<typeof startBroker>>;
let node: AgentHandle;
let isolated: AgentHandle;

function deliveryBroker() {
  return brokerConfig(
    { worker: TOKEN },
    {
      port: PORT,
      capabilities: {
        worker: [
          { operation: 'publish', targets: ['worker'] },
          { operation: 'subscribe', targets: ['worker'] },
        ],
      },
      topics: {
        'generic.events': {
          producer: 'worker',
          subscribers: ['worker'],
          delivery: 'ordered',
          maxSubscribers: 4,
        },
      },
    },
  );
}

function nodeConfig(port: number, socket: string) {
  return NodeConfigSchema.parse({
    brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: TOKEN }],
    nodeId: 'worker',
    events: { publish: ['generic.events'], subscribe: ['generic.events'] },
    agentSocket: join(root, socket),
    ...(port === DEAD_PORT ? { admission: { publishAckTimeoutMs: 100 } } : {}),
  });
}

beforeAll(async () => {
  broker = await startBroker(deliveryBroker());
  node = await startAgent(nodeConfig(PORT, 'live.sock'));
  // Nothing listens on DEAD_PORT: this node can never reach a broker at all.
  isolated = await startAgent(nodeConfig(DEAD_PORT, 'isolated.sock'));
  await waitConnected(node);
});

afterAll(async () => {
  await isolated?.stop();
  await node?.stop();
  await broker?.stop();
});

function publish(seq: number, data = `event-${seq}`) {
  return {
    topic: 'generic.events',
    bootId: BOOT,
    seq,
    observedAt: null,
    cursor: null,
    data,
  };
}

test('a node with no broker at all still delivers to its own subscriber', async () => {
  // The acceptance that matters most: delivery inside one machine must not depend on reaching
  // another one. Before this, an isolated node could not notify itself.
  const subscription = isolated.subscribeEvents({
    topic: 'generic.events',
    resume: null,
  });
  const ack = await isolated.publishEvent(publish(0, 'from an isolated node'));

  // `ok` keeps meaning exactly what it meant — did the brokers take it — so an isolated publish is
  // still false. Letting a local delivery flip it would make `ok` mean different things depending
  // on who happens to be subscribed.
  expect(ack.ok).toBe(false);
  expect(ack.failure).toBe('transport');
  // And the detail says the thing the boolean deliberately does not.
  expect(ack.detail).toContain('local subscriber');

  const delivery = await subscription.next();
  expect(delivery.done).toBe(false);
  expect(seqOf(delivery.value)).toBe(0);
  expect(
    Buffer.from(
      z.looseObject({ data: z.string() }).parse(delivery.value).data,
      'base64',
    ).toString('utf8'),
  ).toBe('from an isolated node');
  await subscription.return?.();
});

test('a connected node delivers locally and the broker copy is dropped as the duplicate', async () => {
  const subscription = node.subscribeEvents({ topic: 'generic.events', resume: null });
  const ack = await node.publishEvent(publish(1, 'same machine'));
  expect(ack.ok).toBe(true);

  const first = await subscription.next();
  expect(seqOf(first.value)).toBe(1);

  // The broker's copy of sequence 1 arrives later. It must not be delivered twice — and the rule
  // that drops it is the same one that already reconciles two brokers, not a new one written here.
  const second = await Promise.race([
    subscription.next().then((r) => r.value),
    Bun.sleep(600).then(() => 'nothing else arrived' as const),
  ]);
  expect(second).toBe('nothing else arrived');
  await subscription.return?.();
});

test('the local copy arrives before the network could have carried it back', async () => {
  const subscription = node.subscribeEvents({ topic: 'generic.events', resume: null });
  const started = performance.now();
  void node.publishEvent(publish(2, 'timed'));
  const delivery = await subscription.next();
  const elapsed = performance.now() - started;

  expect(seqOf(delivery.value)).toBe(2);
  // Not a benchmark — a proof of path. A round trip through a broker cannot be this fast even on
  // loopback with a real handshake, and on the fleet the same trip measured 467 ms.
  expect(elapsed).toBeLessThan(50);
  await subscription.return?.();
});

test('order within the producer stream survives having two sources', async () => {
  const subscription = node.subscribeEvents({ topic: 'generic.events', resume: null });
  for (let seq = 10; seq <= 13; seq += 1) await node.publishEvent(publish(seq));
  const seen: number[] = [];
  for (let index = 0; index < 4; index += 1) {
    const delivery = await subscription.next();
    seen.push(seqOf(delivery.value));
  }
  expect(seen).toEqual([10, 11, 12, 13]);
  await subscription.return?.();
});

test('a terminal refusal still reaches a consumer, though the local source never ends', async () => {
  // The defect this integration introduced and this test now prevents: the local source waits for
  // the next publish forever, and the merge only delivered a collected refusal once EVERY source
  // had finished. A denied consumer hung instead of being told it was denied.
  const subscription = node.subscribeEvents({
    topic: 'not-a-declared-topic',
    resume: null,
  });
  const denial = await Promise.race([
    subscription.next(),
    Bun.sleep(3_000).then(() => 'hung' as const),
  ]);
  if (denial === 'hung') throw new Error('the refused subscription never answered');
  expect(fieldsOf(denial.value).failure).toBe('denied');
  await subscription.return?.();
});

test('one real Unix subscription survives isolated publisher boots without reconnect', async () => {
  const controller = new AbortController();
  const res = await fetch('http://localhost/wire/events/subscribe', {
    unix: isolated.socketPath,
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ topic: 'generic.events' }),
    signal: controller.signal,
  });
  expect(res.status).toBe(200);
  if (!res.body) throw new Error('subscription body absent');
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buffered = '';
  const read = async () => {
    for (;;) {
      const end = buffered.indexOf('\n');
      if (end >= 0) {
        const line = buffered.slice(0, end).trim();
        buffered = buffered.slice(end + 1);
        if (line) return LocalEventDeliverySchema.parse(JSON.parse(line));
        continue;
      }
      const part = await reader.read();
      if (part.done) throw new Error('subscription closed before boot successor');
      buffered += decoder.decode(part.value, { stream: true });
    }
  };
  try {
    const old = crypto.randomUUID();
    const fresh = crypto.randomUUID();
    await isolated.publishEvent({ ...publish(10), bootId: old });
    expect(await read()).toMatchObject({ bootId: old, seq: 10 });
    await isolated.publishEvent({ ...publish(0), bootId: fresh });
    expect(await read()).toMatchObject({
      reason: 'boot-change',
      bootId: old,
      nextBootId: fresh,
    });
    expect(await read()).toMatchObject({ bootId: fresh, seq: 0 });
    await isolated.publishEvent({ ...publish(1), bootId: fresh });
    expect(await read()).toMatchObject({ bootId: fresh, seq: 1 });
  } finally {
    controller.abort();
    // tolerates: the aborted request already ended this reader
    await reader.cancel().catch(() => {});
  }
});

async function startOfflineBoundedAgent(
  socket: string,
  maxEventBufferedPerSubscription: number,
) {
  return startAgent(
    NodeConfigSchema.parse({
      brokers: [{ id: 'primary', url: `http://127.0.0.1:${DEAD_PORT}`, token: TOKEN }],
      nodeId: 'worker',
      events: { publish: ['generic.events'], subscribe: ['generic.events'] },
      agentSocket: join(root, socket),
      admission: { publishAckTimeoutMs: 100, maxEventBufferedPerSubscription },
    }),
  );
}

test('offline publish reports local drops instead of claiming delivery to a full subscriber queue', async () => {
  const agent = await startOfflineBoundedAgent('q1.sock', 1);
  const client = createWireClient({ socketPath: agent.socketPath });
  const slow = agent.subscribeEvents({ topic: 'generic.events', resume: null });
  try {
    const first = await client.publish(publish(0, 'accepted-first'));
    expect(first.ok).toBe(false);
    expect(first.failure).toBe('transport');
    expect(first.detail).toContain('delivered to 1 local subscriber(s)');
    expect(first.detail).not.toContain('dropped');
    expect(first.localDelivery).toEqual({ accepted: 1, dropped: 0 });

    const overflow = await client.publish(publish(1, 'dropped-second'));
    expect(overflow.ok).toBe(false);
    expect(overflow.failure).toBe('transport');
    expect(overflow.detail).not.toContain('delivered to');
    expect(overflow.detail).toContain('dropped for 1 full local queue(s)');
    expect(overflow.localDelivery).toEqual({ accepted: 0, dropped: 1 });

    expect(await slow.next()).toMatchObject({ done: false, value: { seq: 0 } });
    expect(await slow.next()).toMatchObject({
      done: false,
      value: { failure: 'denied', refusal: 'capacity' },
    });
    expect((await slow.next()).done).toBe(true);

    const afterDetach = await client.publish(publish(2, 'no-readers'));
    expect(afterDetach.detail).toBe(
      'no broker lane connected before publish dispatch deadline',
    );
    expect(afterDetach.localDelivery).toEqual({ accepted: 0, dropped: 0 });

    const status = await client.status();
    expect(status.events.localDelivery).toEqual({ accepted: 1, dropped: 1 });
  } finally {
    await slow.return?.();
    client.close();
    await agent.stop();
  }
});

test('offline shared live queue counts accepted and dropped readers accurately across fan-out', async () => {
  const agent = await startOfflineBoundedAgent('q2.sock', 1);
  const client = createWireClient({ socketPath: agent.socketPath });
  const free = agent.subscribeEvents({ topic: 'generic.events', resume: null });
  const slow = agent.subscribeEvents({ topic: 'generic.events', resume: null });
  try {
    expect((await client.status()).events.activeSubscriptions).toBe(2);

    const both = await client.publish(publish(0, 'both-accept'));
    expect(both.detail).toContain('delivered to 2 local subscriber(s)');
    expect(both.detail).not.toContain('dropped');
    expect(both.localDelivery).toEqual({ accepted: 2, dropped: 0 });

    // Free reader drains its slot; slow reader stays full at buffer=1.
    expect(await free.next()).toMatchObject({ done: false, value: { seq: 0 } });

    const split = await client.publish(publish(1, 'one-accept-one-drop'));
    expect(split.detail).toContain(
      'delivered to 1 local subscriber(s), dropped for 1 full local queue(s)',
    );
    expect(split.localDelivery).toEqual({ accepted: 1, dropped: 1 });

    expect(await free.next()).toMatchObject({ done: false, value: { seq: 1 } });
    expect(await slow.next()).toMatchObject({ done: false, value: { seq: 0 } });
    expect(await slow.next()).toMatchObject({
      done: false,
      value: { failure: 'denied', refusal: 'capacity' },
    });
    expect((await slow.next()).done).toBe(true);

    expect((await client.status()).events.localDelivery).toEqual({
      accepted: 3,
      dropped: 1,
    });

    const survivor = await client.publish(publish(2, 'free-still-alive'));
    expect(survivor.detail).toContain('delivered to 1 local subscriber(s)');
    expect(survivor.detail).not.toContain('dropped');
    expect(survivor.localDelivery).toEqual({ accepted: 1, dropped: 0 });
    expect(await free.next()).toMatchObject({ done: false, value: { seq: 2 } });

    expect((await client.status()).events.localDelivery).toEqual({
      accepted: 4,
      dropped: 1,
    });
  } finally {
    await free.return?.();
    await slow.return?.();
    client.close();
    await agent.stop();
  }
});

test('offline separate queues (live free + resumed slow) count only accepted and overflowed deliveries', async () => {
  const agent = await startOfflineBoundedAgent('q3.sock', 1);
  const client = createWireClient({ socketPath: agent.socketPath });
  const liveFree = agent.subscribeEvents({ topic: 'generic.events', resume: null });
  const resumedSlow = agent.subscribeEvents({
    topic: 'generic.events',
    resume: { bootId: BOOT, afterSeq: 4 },
  });
  try {
    // seq=4 is at the resumed subscriber's cursor (afterSeq=4) and is dropped as stale, not full.
    const staleForResumed = await client.publish(publish(4, 'live-only'));
    expect(staleForResumed.detail).toContain('delivered to 1 local subscriber(s)');
    expect(staleForResumed.detail).not.toContain('dropped');
    expect(staleForResumed.localDelivery).toEqual({ accepted: 1, dropped: 0 });
    expect(await liveFree.next()).toMatchObject({ done: false, value: { seq: 4 } });

    // seq=5 advances contiguously for both queues (no inferred gap).
    const acceptedByBoth = await client.publish(publish(5, 'both-queues'));
    expect(acceptedByBoth.detail).toContain('delivered to 2 local subscriber(s)');
    expect(acceptedByBoth.localDelivery).toEqual({ accepted: 2, dropped: 0 });
    expect(await liveFree.next()).toMatchObject({ done: false, value: { seq: 5 } });

    // liveFree drained seq=5; resumedSlow still holds seq=5 in its 1-item buffer.
    const overflowResumed = await client.publish(publish(6, 'resumed-overflow'));
    expect(overflowResumed.detail).toContain(
      'delivered to 1 local subscriber(s), dropped for 1 full local queue(s)',
    );
    expect(overflowResumed.localDelivery).toEqual({ accepted: 1, dropped: 1 });

    expect(await liveFree.next()).toMatchObject({ done: false, value: { seq: 6 } });
    expect(await resumedSlow.next()).toMatchObject({ done: false, value: { seq: 5 } });
    expect(await resumedSlow.next()).toMatchObject({
      done: false,
      value: { failure: 'denied', refusal: 'capacity' },
    });
    expect((await resumedSlow.next()).done).toBe(true);

    expect((await client.status()).events.localDelivery).toEqual({
      accepted: 4,
      dropped: 1,
    });
  } finally {
    await liveFree.return?.();
    await resumedSlow.return?.();
    client.close();
    await agent.stop();
  }
});

test('localDelivery stays additive on door/SDK schemas while wire EventAckSchema remains strict', async () => {
  const offlineAck = {
    ok: false,
    failure: 'transport' as const,
    refusal: 'none' as const,
    retryAfterMs: null,
    transportCause: 'no-connected-lane' as const,
    detail:
      'no broker lane connected before publish dispatch deadline; dropped for 1 full local queue(s)',
    localDelivery: { accepted: 0, dropped: 1 },
  };
  // Negative control: broker-to-node wire EventAckSchema rejects local-only fields.
  expect(EventAckSchema.safeParse(offlineAck).success).toBe(false);
  expect(LocalEventPublishResultSchema.parse(offlineAck)).toEqual(offlineAck);

  // Forward-compatible client reader preserves localDelivery while stripping unknown fields.
  expect(
    PublishResultSchema.parse({
      ...offlineAck,
      futureTop: true,
      localDelivery: { accepted: 0, dropped: 1, futureNested: 'ignored' },
    }),
  ).toEqual(offlineAck);

  // Contradictory refusals remain rejected on the door publish reader.
  expect(
    PublishResultSchema.safeParse({ ...offlineAck, failure: 'none', refusal: 'capacity' })
      .success,
  ).toBe(false);

  // Status reader strips unknown fields inside events.localDelivery.
  const client = createWireClient({ socketPath: isolated.socketPath });
  try {
    const liveStatus = await client.status();
    expect(liveStatus.events.localDelivery).toBeDefined();
    const parsed = StatusResultSchema.parse({
      ...liveStatus,
      events: {
        ...liveStatus.events,
        localDelivery: { accepted: 2, dropped: 3, futureCounter: 99 },
      },
    });
    expect(parsed.events.localDelivery).toEqual({ accepted: 2, dropped: 3 });
  } finally {
    client.close();
  }
});
