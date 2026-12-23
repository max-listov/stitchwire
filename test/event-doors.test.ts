import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { rmSync } from 'node:fs';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { Agent } from '../packages/runtime/src/node/agent-contract.ts';
import { fieldsOf } from './narrow.ts';
import { brokerConfig, brokerHealth, freePort, until, waitConnected } from './support.ts';
import { temporaryFile } from './temporary.ts';

const TOKEN_P = 'u'.repeat(40);
const TOKEN_S = 'v'.repeat(40);
const TOKEN_D = 'w'.repeat(40);
const BOOT = crypto.randomUUID();
const TOKENS = { publisher: TOKEN_P, subscriber: TOKEN_S, observer: TOKEN_D };

interface ChunkReader {
  read(): Promise<{ done: boolean; value?: Uint8Array }>;
}

/**
 * Read the next real NDJSON line from an open reader, skipping the door's keep-alive blanks. Every
 * reader on this contract does exactly this — including `stitchwire` itself — so a test that did
 * not would be testing a stricter contract than the one the door publishes.
 */
async function nextLine(
  reader: ChunkReader,
  decoder = new TextDecoder(),
  buffered = '',
): Promise<Record<string, unknown>> {
  let pending = buffered;
  for (;;) {
    for (;;) {
      const newline = pending.indexOf('\n');
      if (newline < 0) break;
      const line = pending.slice(0, newline).trim();
      pending = pending.slice(newline + 1);
      if (line !== '') return fieldsOf(JSON.parse(line));
    }
    const chunk = await reader.read();
    if (chunk.done) throw new Error('subscription ended before a frame arrived');
    pending += decoder.decode(chunk.value, { stream: true });
  }
}

async function firstLine(response: Response): Promise<Record<string, unknown>> {
  const reader = response.body?.getReader();
  if (reader === undefined) throw new Error('subscription response has no body');
  try {
    return await nextLine(reader);
  } finally {
    await reader.cancel();
  }
}

describe('Unix event producer and consumer doors', () => {
  const port = freePort();
  const publisherSocket = temporaryFile('event-publisher.sock');
  const subscriberSocket = temporaryFile('event-subscriber.sock');
  const deniedSocket = temporaryFile('event-denied.sock');
  let broker: Awaited<ReturnType<typeof startBroker>>;
  let publisher: Awaited<ReturnType<typeof startAgent>>;
  let subscriber: Awaited<ReturnType<typeof startAgent>>;
  let denied: Agent;
  const liveSubscriptions = async () => (await brokerHealth(port)).events.subscriptions;

  beforeAll(async () => {
    for (const path of [publisherSocket, subscriberSocket, deniedSocket])
      rmSync(path, { force: true });
    broker = await startBroker(
      brokerConfig(TOKENS, {
        port,
        capabilities: {
          publisher: [{ operation: 'publish', targets: ['publisher'] }],
          subscriber: [{ operation: 'subscribe', targets: ['publisher'] }],
          // rpc only, so the test can prove publish/subscribe are not implied by it
          observer: [{ operation: 'peer', targets: ['publisher'] }],
        },
        commandGrants: [{ caller: 'observer', targets: ['publisher'], command: 'echo' }],
        topics: {
          'generic.events': {
            producer: 'publisher',
            subscribers: ['subscriber', 'observer'],
            delivery: 'ordered',
            maxSubscribers: 2,
          },
          'denied.events': {
            producer: 'observer',
            subscribers: ['subscriber'],
            delivery: 'latest-wins',
            maxSubscribers: 1,
          },
        },
      }),
    );
    const lane = (token: string) => ({
      brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }],
      allow: {},
      streams: {},
    });
    publisher = await startAgent(
      NodeConfigSchema.parse({
        ...lane(TOKEN_P),
        nodeId: 'publisher',
        events: { publish: ['generic.events'], subscribe: [] },
        agentSocket: publisherSocket,
      }),
    );
    subscriber = await startAgent(
      NodeConfigSchema.parse({
        ...lane(TOKEN_S),
        nodeId: 'subscriber',
        events: { publish: [], subscribe: ['generic.events'] },
        agentSocket: subscriberSocket,
      }),
    );
    denied = await startAgent(
      NodeConfigSchema.parse({
        ...lane(TOKEN_D),
        nodeId: 'observer',
        events: { publish: ['denied.events'], subscribe: ['generic.events'] },
        agentSocket: deniedSocket,
      }),
    );
    await waitConnected(publisher, subscriber, denied);
  });

  afterAll(async () => {
    await publisher?.stop();
    await subscriber?.stop();
    await denied?.stop();
    await broker?.stop();
    for (const path of [publisherSocket, subscriberSocket, deniedSocket])
      rmSync(path, { force: true });
  });

  test('reconnect/subscription starts live and never replays a prior event or cursor', async () => {
    expect(
      (
        await publisher.publishEvent({
          topic: 'generic.events',
          bootId: BOOT,
          seq: 0,
          observedAt: null,
          cursor: 'provenance-0',
          data: 'before-subscribe',
        })
      ).ok,
    ).toBe(true);
    const subscription = subscriber.subscribeEvents({
      topic: 'generic.events',
      resume: null,
    });
    const next = subscription.next();
    const first = await Promise.race([
      next.then(() => 'event'),
      Bun.sleep(100).then(() => 'timeout'),
    ]);
    expect(first).toBe('timeout');
    expect(
      (
        await publisher.publishEvent({
          topic: 'generic.events',
          bootId: BOOT,
          seq: 1,
          observedAt: new Date().toISOString(),
          cursor: 'provenance-1',
          data: 'after-subscribe',
        })
      ).ok,
    ).toBe(true);
    const delivered = await next;
    expect(delivered.done).toBe(false);
    expect(!delivered.done && 'seq' in delivered.value && delivered.value.seq).toBe(1);
    await subscription.return?.();
  });

  test('Unix NDJSON subscribe and JSON publish doors carry one bounded event', async () => {
    // The previous case withdraws its subscription asynchronously; start from a broker holding none.
    expect(await until(async () => (await liveSubscriptions()) === 0)).toBe(true);
    const responsePromise = fetch('http://localhost/wire/events/subscribe', {
      unix: subscriberSocket,
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ topic: 'generic.events' }),
    });
    // A subscription starts live, so the event is published only once the broker holds it.
    expect(await until(async () => (await liveSubscriptions()) === 1)).toBe(true);
    const published = await fetch('http://localhost/wire/events/publish', {
      unix: publisherSocket,
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        topic: 'generic.events',
        bootId: BOOT,
        seq: 2,
        data: 'unix-event',
      }),
    });
    const ack = await published.json();
    expect(ack).toMatchObject({ ok: true, failure: 'none' });
    const response = await responsePromise;
    expect(response.status).toBe(200);
    const event = await firstLine(response);
    expect(event.seq).toBe(2);
    expect(Buffer.from(String(event.data), 'base64').toString()).toBe('unix-event');
  });

  test('publish and subscribe capabilities are independent and retired ACL grants neither', async () => {
    const subscription = denied.subscribeEvents({
      topic: 'generic.events',
      resume: null,
    });
    const denial = await subscription.next();
    expect(denial.done).toBe(false);
    expect(!denial.done && 'failure' in denial.value && denial.value.failure).toBe(
      'denied',
    );
    await subscription.return?.();
    expect((await denied.status()).events.activeSubscriptions).toBe(0);

    const publishDenial = await denied.publishEvent({
      topic: 'denied.events',
      bootId: crypto.randomUUID(),
      seq: 0,
      observedAt: null,
      cursor: null,
      data: 'denied',
    });
    expect(publishDenial.failure).toBe('denied');
  });

  test('a door consumer that says where it stopped is answered before anything else arrives', async () => {
    for (const seq of [3, 4]) {
      const ack = await publisher.publishEvent({
        topic: 'generic.events',
        bootId: BOOT,
        seq,
        observedAt: null,
        cursor: null,
        data: `while-away-${seq}`,
      });
      expect(ack.ok).toBe(true);
    }
    const response = await fetch('http://localhost/wire/events/subscribe', {
      unix: subscriberSocket,
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        topic: 'generic.events',
        resume: { bootId: BOOT, afterSeq: 2 },
      }),
    });
    // No further publish happens here on purpose: the answer must not depend on the topic speaking.
    expect(await firstLine(response)).toMatchObject({
      fromSeq: 3,
      toSeq: 4,
      reason: 'resume',
    });
  });

  test('a subscription with nothing to say answers at once and keeps itself alive', async () => {
    // The previous case withdraws its subscription asynchronously; start from a broker holding none.
    expect(await until(async () => (await liveSubscriptions()) === 0)).toBe(true);
    // Bun sends no response headers until the body produces something, and resets an idle request
    // after ten seconds. A topic being quiet is its normal state, so both would turn a healthy
    // subscription into a consumer that hangs and then reconnects forever.
    const response = await fetch('http://localhost/wire/events/subscribe', {
      unix: subscriberSocket,
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      // Caught up at seq 4 (the previous case's high-water): the broker has nothing to replay or
      // gap-report, and live seq 5 passes the consumer's `afterSeq` floor without an overflow gap.
      body: JSON.stringify({
        topic: 'generic.events',
        resume: { bootId: BOOT, afterSeq: 4 },
      }),
    });
    expect(response.status).toBe(200);
    const reader = response.body?.getReader();
    if (reader === undefined) throw new Error('subscription response has no body');
    let cancelled = false;
    try {
      const decoder = new TextDecoder();
      // No publication has happened yet: receiving HTTP 200 and the initial blank keep-alive chunk
      // proves headers and keep-alive arrive before the topic speaks, with the suite's hang ceiling
      // guarding against a stall (ADR 0012).
      const chunk = await reader.read();
      expect(chunk.done).toBe(false);
      // The cursor matches the broker's view, so there is nothing to report: the first bytes are
      // the keep-alive newline, proving bytes were actually flushed rather than stalled.
      const initial = decoder.decode(chunk.value, { stream: true });
      expect(initial.length).toBeGreaterThan(0);
      expect(initial.trim()).toBe('');
      // A pause after observing headers and keep-alive must not alter the verdict.
      await Bun.sleep(20);
      // Wait boundedly for broker admission so the negative control and live publish see the active slot.
      expect(await until(async () => (await liveSubscriptions()) === 1)).toBe(true);
      // Negative control (100ms ceiling): while the stream stays open without a close signal, the
      // release condition must not pass.
      expect(await until(async () => (await liveSubscriptions()) === 0, 100)).toBe(false);
      // Continue from seq 4 published by the previous case so the live event arrives without an overflow gap.
      const ack = await publisher.publishEvent({
        topic: 'generic.events',
        bootId: BOOT,
        seq: 5,
        observedAt: null,
        cursor: null,
        data: 'after-keepalive',
      });
      expect(ack.ok).toBe(true);
      const deliveredEvent = await nextLine(reader, decoder, initial);
      expect(deliveredEvent).toMatchObject({
        topic: 'generic.events',
        bootId: BOOT,
        seq: 5,
        encoding: 'base64',
      });
      expect(Buffer.from(String(deliveredEvent.data), 'base64').toString('utf8')).toBe(
        'after-keepalive',
      );
      await reader.cancel();
      cancelled = true;
      // Closing the door's stream unsubscribes asynchronously; the slot is free once the broker says so.
      expect(await until(async () => (await liveSubscriptions()) === 0)).toBe(true);
    } finally {
      if (!cancelled) await reader.cancel();
    }
  });
});
