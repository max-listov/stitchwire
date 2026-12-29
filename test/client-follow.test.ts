import { expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  createWireClient,
  type FollowItem,
  type WireFeed,
} from '../packages/client/src/index.ts';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { withDoor } from './client-fixture.ts';
import { NAMESPACE, startEventStand, TOPIC } from './event-stand.ts';
import { brokerLane, until } from './support.ts';

/** Reads until an item satisfies `last`, and gives everything read, that one included. */
async function readTo(
  feed: WireFeed<FollowItem>,
  last: (item: FollowItem) => boolean,
): Promise<FollowItem[]> {
  const seen: FollowItem[] = [];
  for (;;) {
    const next = await feed.next();
    if (next.done)
      throw new Error(`the subscription ended after ${JSON.stringify(seen)}`);
    seen.push(next.value);
    if (last(next.value)) return seen;
  }
}
/** Two lives of one producer, by the letter a comparison shows. */
const BOOTS = { a: crypto.randomUUID(), b: crypto.randomUUID() };
const letter = (bootId: string) => (bootId === BOOTS.a ? 'a' : 'b');
const isState = (state: string) => (item: FollowItem) =>
  item.kind === 'state' && item.state === state;
const isEvent = (item: FollowItem) => item.kind === 'event';
/** One word for each item, so that an order can be compared whole. */
const brief = (items: FollowItem[]) =>
  items.map((item) =>
    item.kind === 'state'
      ? item.state
      : item.kind === 'event'
        ? `${letter(item.frame.bootId)}:${item.frame.seq}`
        : item.kind,
  );

test('through a broker: the node restarts, and the subscription returns and names what was lost', async () => {
  const stand = await startEventStand(['reader']);
  const root = mkdtempSync(join(tmpdir(), 'wire-follow-'));
  const node = () =>
    startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        brokers: brokerLane(stand.port, stand.token('reader')),
        agentSocket: join(root, 'agent.sock'),
        events: { namespaces: { subscribe: [NAMESPACE] } },
      }),
    );
  expect(await stand.declared('')).toBe(true);
  let reader = await node();
  using wire = createWireClient({ socketPath: reader.socketPath });
  const feed = wire.follow(
    { topic: TOPIC },
    { producer: 'producer', minPauseMs: 20, maxPauseMs: 100 },
  );
  try {
    expect(brief(await readTo(feed, isState('ready'))).at(-1)).toBe('ready');
    expect(await stand.publish(BOOTS.a, 1)).toMatchObject({ ok: true });
    expect(brief(await readTo(feed, isEvent))).toEqual(['a:1']);

    await reader.stop();
    const [ended] = await readTo(feed, isState('waiting'));
    expect(ended).toMatchObject({ problem: { detail: expect.any(String) } });
    // Nobody reads now, so these two are gone for this reader.
    await stand.publish(BOOTS.a, 2);
    await stand.publish(BOOTS.a, 3);
    reader = await node();
    await readTo(feed, isState('ready'));
    await stand.publish(BOOTS.a, 4);
    const after = await readTo(feed, isEvent);
    expect(brief(after)).toEqual(['missed', 'a:4']);
    expect(after[0]).toEqual({
      kind: 'missed',
      after: { bootId: BOOTS.a, seq: 1 },
      next: { bootId: BOOTS.a, seq: 4 },
    });

    // A new life of the producer is announced by the broker, on the connection that stands.
    expect(await stand.publish(BOOTS.b, 0)).toMatchObject({ ok: true });
    const epoch = await readTo(feed, isEvent);
    expect(epoch[0]).toMatchObject({
      kind: 'gap',
      frame: { reason: 'boot-change', nextBootId: BOOTS.b },
    });
    expect(brief(epoch).at(-1)).toBe('b:0');
  } finally {
    await feed.return();
    await reader.stop();
    await stand.stop();
    rmSync(root, { recursive: true, force: true });
  }
});

const event = (
  subscriptionId: string,
  boot: keyof typeof BOOTS,
  seq: number,
  producer = 'worker',
) => ({
  v: LOCAL_API_VERSION,
  subscriptionId,
  topic: 'test.follow',
  producer,
  bootId: BOOTS[boot],
  seq,
  observedAt: null,
  cursor: null,
  encoding: 'base64',
  data: Buffer.from(`${seq}`).toString('base64'),
  bytes: `${seq}`.length,
});
const state = (subscriptionId: string, subscriptionState: 'opening' | 'ready') => ({
  v: LOCAL_API_VERSION,
  subscriptionId,
  topic: 'test.follow',
  subscriptionState,
  lanes: subscriptionState === 'ready' ? ['lane'] : [],
});
const refused = {
  v: LOCAL_API_VERSION,
  subscriptionId: null,
  topic: 'test.follow',
  from: 'broker',
  failure: 'denied',
  refusal: 'policy',
  retryAfterMs: null,
  transportCause: null,
  detail: 'not yet allowed',
};

/** A door that answers each subscription with the next of these; the last one stays open. */
async function withAttempts(
  attempts: readonly ((id: string) => object[])[],
  run: (socketPath: string, count: () => number) => Promise<void>,
) {
  let count = 0;
  await withDoor(
    (_request, response) => {
      const lines = attempts[Math.min(count, attempts.length - 1)]?.(crypto.randomUUID());
      count += 1;
      response.writeHead(200, { 'content-type': 'application/x-ndjson' });
      response.write(lines?.map((line) => `${JSON.stringify(line)}\n`).join('') ?? '');
      if (count < attempts.length) response.end();
    },
    (socketPath) => run(socketPath, () => count),
  );
}
const quick = { minPauseMs: 1, maxPauseMs: 5 };

test('a refusal is told with its reason and asked again, because a grant may come', async () => {
  await withAttempts(
    [() => [refused], (id) => [state(id, 'ready'), event(id, 'a', 7)]],
    async (socketPath) => {
      using wire = createWireClient({ socketPath });
      const feed = wire.follow({ topic: 'test.follow' }, quick);
      const items = await readTo(feed, isEvent);
      // The first event of a reader is a beginning, not a loss.
      expect(brief(items)).toEqual(['opening', 'waiting', 'opening', 'ready', 'a:7']);
      expect(items[1]).toMatchObject({
        problem: { detail: 'not yet allowed', cause: { refusal: 'policy' } },
      });
      await feed.return();
    },
  );
});

test('a failure of the connection is told by its first cause, not only by its kind', async () => {
  const root = mkdtempSync(join(tmpdir(), 'wire-follow-'));
  mkdirSync(join(root, 'real'), { mode: 0o700 });
  symlinkSync(join(root, 'real'), join(root, 'link'));
  try {
    using wire = createWireClient({ socketPath: join(root, 'link', 'agent.sock') });
    const feed = wire.follow({ topic: 'test.follow' }, quick);
    const [, waiting] = await readTo(feed, isState('waiting'));
    expect(waiting).toMatchObject({
      problem: {
        detail: expect.stringMatching(/: .*symlink/),
        cause: { name: 'WireClientError' },
      },
    });
    await feed.return();
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('between two connections: nothing twice, no loss where there is none, and another life named', async () => {
  await withAttempts(
    [
      (id) => [state(id, 'ready'), event(id, 'a', 1), event(id, 'a', 2)],
      (id) => [state(id, 'ready'), event(id, 'a', 2), event(id, 'a', 3)],
      (id) => [state(id, 'ready'), event(id, 'b', 1)],
    ],
    async (socketPath) => {
      using wire = createWireClient({ socketPath });
      const feed = wire.follow({ topic: 'test.follow' }, quick);
      const items = await readTo(
        feed,
        (item) => item.kind === 'event' && item.frame.bootId === BOOTS.b,
      );
      expect(
        brief(items).filter((word) => !/^(opening|ready|waiting)$/.test(word)),
      ).toEqual(['a:1', 'a:2', 'a:3', 'missed', 'b:1']);
      await feed.return();
    },
  );
});

test("another producer's events are not handed on", async () => {
  await withAttempts(
    [
      (id) => [state(id, 'ready'), event(id, 'a', 1, 'stranger')],
      (id) => [state(id, 'ready'), event(id, 'a', 1)],
    ],
    async (socketPath) => {
      using wire = createWireClient({ socketPath });
      const feed = wire.follow(
        { topic: 'test.follow' },
        { ...quick, producer: 'worker' },
      );
      const items = await readTo(feed, isEvent);
      expect(items.at(-1)).toMatchObject({ frame: { producer: 'worker' } });
      expect(items.find(isState('waiting'))).toMatchObject({
        problem: { cause: { code: 'invalid-response' } },
      });
      await feed.return();
    },
  );
});

test('closing, aborting or closing the client ends the attempts, in a pause too', async () => {
  await withAttempts(
    Array.from({ length: 100 }, () => () => [refused]),
    async (socketPath, count) => {
      // A pause no test would sit through: only an end that wakes it lets these reads finish.
      const slow = { minPauseMs: 600_000, maxPauseMs: 600_000 };
      const wire = createWireClient({ socketPath });
      const closed = wire.follow({ topic: 'test.follow' }, slow);
      await readTo(closed, isState('waiting'));
      const read = closed.next();
      closed.close();
      expect(await read).toEqual({ done: true, value: undefined });
      expect(await closed.next()).toEqual({ done: true, value: undefined });

      const abort = new AbortController();
      const aborted = wire.follow(
        { topic: 'test.follow' },
        { ...slow, signal: abort.signal },
      );
      await readTo(aborted, isState('waiting'));
      const pending = aborted.next().catch((error: unknown) => error);
      abort.abort();
      expect(await pending).toMatchObject({ code: 'cancelled' });

      const left = wire.follow({ topic: 'test.follow' }, quick);
      await readTo(left, isState('waiting'));
      wire.close();
      await expect(readTo(left, isEvent)).rejects.toMatchObject({ code: 'closed' });
      const attempts = count();
      expect(await until(() => count() > attempts, 100)).toBe(false);
    },
  );
});

test('a wrong topic or pause is refused at once, not retried', () => {
  using wire = createWireClient({ socketPath: '/tmp/none.sock' });
  expect(() => wire.follow({ topic: '' })).toThrow('Invalid Wire client request');
  expect(() => wire.follow({ topic: 'test.follow' }, { minPauseMs: 0 })).toThrow('pause');
});
