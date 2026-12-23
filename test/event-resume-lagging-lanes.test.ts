import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { rmSync } from 'node:fs';
import { createWireClient, type WireClient } from '../packages/client/src/index.ts';
import type { WireFeed } from '../packages/local-client/src/feed.ts';
import type { EventItem } from '../packages/local-client/src/readers.ts';
import type { BrokerHandle } from '../packages/runtime/src/broker/contracts.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { AgentHandle } from '../packages/runtime/src/node/agent-contract.ts';
import { brokerConfig, brokerHealth, freePort, until, waitConnected } from './support.ts';
import { temporaryFile } from './temporary.ts';

const WORKER_A = 'a'.repeat(40);
const WORKER_B = 'b'.repeat(40);
const READER_A = 'c'.repeat(40);
const READER_B = 'd'.repeat(40);

const TOPIC_SINGLE = 'generic.resume.single';
const TOPIC_MULTI = 'generic.resume.multi';
const TOPIC_LOSS_JUMP = 'generic.resume.loss.jump';
const TOPIC_LOSS_RETAIN = 'generic.resume.loss.retain';
const TOPIC_BOOT_KNOWN = 'generic.resume.boot.known';
const TOPIC_BOOT_EMPTY_ORDERED = 'generic.resume.boot.empty.ordered';
const TOPIC_BOOT_EMPTY_LATEST = 'generic.resume.boot.empty.latest';
const TOPIC_SAME_EMPTY = 'generic.resume.same.empty';

const ALL_TOPICS = [
  TOPIC_SINGLE,
  TOPIC_MULTI,
  TOPIC_LOSS_JUMP,
  TOPIC_LOSS_RETAIN,
  TOPIC_BOOT_KNOWN,
  TOPIC_BOOT_EMPTY_ORDERED,
  TOPIC_BOOT_EMPTY_LATEST,
  TOPIC_SAME_EMPTY,
];

type FlowItem = Exclude<EventItem, { kind: 'subscription' }>;

/**
 * Drains a Wire event feed into an ordered buffer while preserving the first protocol error so
 * assertions fail immediately with the real `WireClientError` instead of timing out.
 */
class FeedReader {
  private readonly flow: FlowItem[] = [];
  private cursor = 0;
  private latestState: Extract<EventItem, { kind: 'subscription' }>['frame'] | null =
    null;
  private failure: unknown = null;
  private closed = false;
  private readonly pumping: Promise<void>;

  constructor(private readonly feed: WireFeed<EventItem>) {
    this.pumping = this.pump();
  }

  private async pump(): Promise<void> {
    try {
      for await (const item of this.feed) {
        if (item.kind === 'subscription') this.latestState = item.frame;
        else this.flow.push(item);
      }
    } catch (error) {
      if (!this.closed) this.failure = error;
    }
  }

  async waitReady(lanes: readonly string[]): Promise<void> {
    const ok = await until(() => {
      if (this.failure !== null) throw this.failure;
      return (
        this.latestState?.subscriptionState === 'ready' &&
        lanes.every((lane) => this.latestState?.lanes.includes(lane) === true)
      );
    });
    expect(ok).toBe(true);
  }

  async nextFlow(): Promise<FlowItem> {
    const ok = await until(() => {
      if (this.failure !== null) throw this.failure;
      return this.cursor < this.flow.length;
    });
    expect(ok).toBe(true);
    const item = this.flow[this.cursor];
    this.cursor += 1;
    if (item === undefined) throw new Error('expected buffered event feed item');
    return item;
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.feed.return();
    await this.pumping;
  }
}

function topicsDeclaration() {
  const base = { producer: 'worker', subscribers: ['reader'] };
  return {
    [TOPIC_SINGLE]: { ...base, delivery: 'ordered' as const },
    [TOPIC_MULTI]: { ...base, delivery: 'ordered' as const },
    [TOPIC_LOSS_JUMP]: { ...base, delivery: 'ordered' as const },
    [TOPIC_LOSS_RETAIN]: {
      ...base,
      delivery: 'ordered' as const,
      retain: { maxAgeMs: 60_000, maxBytes: 16 },
    },
    [TOPIC_BOOT_KNOWN]: { ...base, delivery: 'ordered' as const },
    [TOPIC_BOOT_EMPTY_ORDERED]: { ...base, delivery: 'ordered' as const, queueDepth: 1 },
    [TOPIC_BOOT_EMPTY_LATEST]: { ...base, delivery: 'latest-wins' as const },
    [TOPIC_SAME_EMPTY]: { ...base, delivery: 'ordered' as const, queueDepth: 1 },
  };
}

function laneBrokerConfig(port: number, workerToken: string, readerToken: string) {
  return brokerConfig(
    { worker: workerToken, reader: readerToken },
    {
      port,
      capabilities: {
        worker: [{ operation: 'publish', targets: ['worker'] }],
        reader: [{ operation: 'subscribe', targets: ['worker'] }],
      },
      topics: topicsDeclaration(),
    },
  );
}

describe('event resume across lagging and empty lanes (end-to-end through SDK door)', () => {
  const portA = freePort();
  const portB = freePort();
  const workerASocket = temporaryFile(`resume-worker-a-${portA}.sock`);
  const workerBSocket = temporaryFile(`resume-worker-b-${portB}.sock`);
  const readerSingleSocket = temporaryFile(`resume-reader-single-${portA}.sock`);
  const readerMultiSocket = temporaryFile(`resume-reader-multi-${portA}.sock`);

  let brokerA: BrokerHandle;
  let brokerB: BrokerHandle;
  let workerA: AgentHandle;
  let workerB: AgentHandle;
  let readerSingle: AgentHandle;
  let readerMulti: AgentHandle;
  let pubA: WireClient;
  let pubB: WireClient;
  let subSingle: WireClient;
  let subMulti: WireClient;

  beforeAll(async () => {
    for (const path of [
      workerASocket,
      workerBSocket,
      readerSingleSocket,
      readerMultiSocket,
    ])
      rmSync(path, { force: true });
    brokerA = await startBroker(laneBrokerConfig(portA, WORKER_A, READER_A));
    brokerB = await startBroker(laneBrokerConfig(portB, WORKER_B, READER_B));

    workerA = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        brokers: [{ id: 'lane-a', url: `http://127.0.0.1:${portA}`, token: WORKER_A }],
        agentSocket: workerASocket,
        events: { publish: ALL_TOPICS, subscribe: [] },
      }),
    );
    workerB = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        brokers: [{ id: 'lane-b', url: `http://127.0.0.1:${portB}`, token: WORKER_B }],
        agentSocket: workerBSocket,
        events: { publish: ALL_TOPICS, subscribe: [] },
      }),
    );
    readerSingle = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        brokers: [{ id: 'lane-a', url: `http://127.0.0.1:${portA}`, token: READER_A }],
        agentSocket: readerSingleSocket,
        events: { publish: [], subscribe: ALL_TOPICS },
      }),
    );
    readerMulti = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        brokers: [
          { id: 'lane-a', url: `http://127.0.0.1:${portA}`, token: READER_A },
          { id: 'lane-b', url: `http://127.0.0.1:${portB}`, token: READER_B },
        ],
        agentSocket: readerMultiSocket,
        events: { publish: [], subscribe: ALL_TOPICS },
      }),
    );

    await waitConnected(workerA, workerB, readerSingle, readerMulti);
    pubA = createWireClient({ socketPath: workerASocket });
    pubB = createWireClient({ socketPath: workerBSocket });
    subSingle = createWireClient({ socketPath: readerSingleSocket });
    subMulti = createWireClient({ socketPath: readerMultiSocket });
  });

  afterAll(async () => {
    pubA?.close();
    pubB?.close();
    subSingle?.close();
    subMulti?.close();
    await readerSingle?.stop();
    await readerMulti?.stop();
    await workerA?.stop();
    await workerB?.stop();
    await brokerA?.stop();
    await brokerB?.stop();
    for (const path of [
      workerASocket,
      workerBSocket,
      readerSingleSocket,
      readerMultiSocket,
    ])
      rmSync(path, { force: true });
  });

  async function publishSeq(
    client: WireClient,
    topic: string,
    bootId: string,
    seq: number,
  ): Promise<void> {
    const ack = await client.publish({ topic, bootId, seq, data: `event-${seq}` });
    expect(ack.ok).toBe(true);
  }

  test('single lagging broker skips stale publishes 1..9 and delivers seq=10 cleanly', async () => {
    const bootId = crypto.randomUUID();
    await publishSeq(pubA, TOPIC_SINGLE, bootId, 0);

    const reader = new FeedReader(
      subSingle.subscribe({
        topic: TOPIC_SINGLE,
        resume: { bootId, afterSeq: 9 },
        lifecycle: true,
      }),
    );
    try {
      await reader.waitReady(['lane-a']);
      for (let seq = 1; seq <= 10; seq += 1)
        await publishSeq(pubA, TOPIC_SINGLE, bootId, seq);

      const first = await reader.nextFlow();
      expect(first.kind).toBe('event');
      if (first.kind === 'event') {
        expect(first.frame.bootId).toBe(bootId);
        expect(first.frame.seq).toBe(10);
        expect(new TextDecoder().decode(first.data)).toBe('event-10');
      }

      await publishSeq(pubA, TOPIC_SINGLE, bootId, 11);
      const second = await reader.nextFlow();
      expect(second.kind).toBe('event');
      if (second.kind === 'event') expect(second.frame.seq).toBe(11);
    } finally {
      await reader.close();
    }
  });

  test('multi-home with lagging and up-to-date brokers skips stale lane events and delivers seq=10 once', async () => {
    const bootId = crypto.randomUUID();
    // Lane A is lagging at seq=0 while lane B is already at seq=9.
    await publishSeq(pubA, TOPIC_MULTI, bootId, 0);
    for (let seq = 0; seq <= 9; seq += 1)
      await publishSeq(pubB, TOPIC_MULTI, bootId, seq);

    const reader = new FeedReader(
      subMulti.subscribe({
        topic: TOPIC_MULTI,
        resume: { bootId, afterSeq: 9 },
        lifecycle: true,
      }),
    );
    try {
      await reader.waitReady(['lane-a', 'lane-b']);
      expect(
        await until(async () => {
          const [a, b] = await Promise.all([brokerHealth(portA), brokerHealth(portB)]);
          const topicA = a.topics.find((entry) => entry.topic === TOPIC_MULTI);
          const topicB = b.topics.find((entry) => entry.topic === TOPIC_MULTI);
          return topicA?.subscribers === 1 && topicB?.subscribers === 1;
        }),
      ).toBe(true);

      for (let seq = 1; seq <= 9; seq += 1)
        await publishSeq(pubA, TOPIC_MULTI, bootId, seq);
      await Promise.all([
        publishSeq(pubB, TOPIC_MULTI, bootId, 10),
        publishSeq(pubA, TOPIC_MULTI, bootId, 10),
      ]);
      await Promise.all([
        publishSeq(pubB, TOPIC_MULTI, bootId, 11),
        publishSeq(pubA, TOPIC_MULTI, bootId, 11),
      ]);

      const tenth = await reader.nextFlow();
      const eleventh = await reader.nextFlow();
      expect(tenth.kind === 'event' && tenth.frame.seq).toBe(10);
      expect(eleventh.kind === 'event' && eleventh.frame.seq).toBe(11);
    } finally {
      await reader.close();
    }
  });

  test('real loss after resume emits trimmed gap then next event (jump and retention)', async () => {
    const bootJump = crypto.randomUUID();
    await publishSeq(pubA, TOPIC_LOSS_JUMP, bootJump, 0);

    const jumpReader = new FeedReader(
      subSingle.subscribe({
        topic: TOPIC_LOSS_JUMP,
        resume: { bootId: bootJump, afterSeq: 9 },
        lifecycle: true,
      }),
    );
    try {
      await jumpReader.waitReady(['lane-a']);
      // Lagging broker jumps from 0 directly to 12; sequences 1..9 are behind the resume cursor,
      // so the consumer must hear only the real missing range 10..11 before event 12.
      await publishSeq(pubA, TOPIC_LOSS_JUMP, bootJump, 12);

      const gap = await jumpReader.nextFlow();
      const event = await jumpReader.nextFlow();
      expect(gap.kind).toBe('gap');
      if (gap.kind === 'gap') {
        expect(gap.frame).toMatchObject({
          bootId: bootJump,
          fromSeq: 10,
          toSeq: 11,
          reason: 'overflow',
        });
      }
      expect(event.kind === 'event' && event.frame.seq).toBe(12);
    } finally {
      await jumpReader.close();
    }

    const bootRetain = crypto.randomUUID();
    // Each payload `event-10` / `event-11` / `event-12` is 8 bytes; with maxBytes=16, seq=10 is
    // evicted while seq=11 and seq=12 remain retained.
    for (let seq = 0; seq <= 12; seq += 1)
      await publishSeq(pubA, TOPIC_LOSS_RETAIN, bootRetain, seq);

    const retainReader = new FeedReader(
      subSingle.subscribe({
        topic: TOPIC_LOSS_RETAIN,
        resume: { bootId: bootRetain, afterSeq: 9 },
        lifecycle: true,
      }),
    );
    try {
      await retainReader.waitReady(['lane-a']);
      const gap = await retainReader.nextFlow();
      const eleven = await retainReader.nextFlow();
      const twelve = await retainReader.nextFlow();
      expect(gap.kind).toBe('gap');
      if (gap.kind === 'gap') {
        expect(gap.frame).toMatchObject({
          bootId: bootRetain,
          fromSeq: 10,
          toSeq: 10,
          reason: 'retention',
        });
      }
      expect(eleven.kind === 'event' && eleven.frame.seq).toBe(11);
      expect(twelve.kind === 'event' && twelve.frame.seq).toBe(12);
    } finally {
      await retainReader.close();
    }
  });

  test('boot-change after afterSeq=9 succeeds when broker already knows the new boot', async () => {
    const oldBoot = crypto.randomUUID();
    const newBoot = crypto.randomUUID();
    await publishSeq(pubA, TOPIC_BOOT_KNOWN, newBoot, 0);

    const reader = new FeedReader(
      subSingle.subscribe({
        topic: TOPIC_BOOT_KNOWN,
        resume: { bootId: oldBoot, afterSeq: 9 },
        lifecycle: true,
      }),
    );
    try {
      await reader.waitReady(['lane-a']);
      const boundary = await reader.nextFlow();
      expect(boundary.kind).toBe('gap');
      if (boundary.kind === 'gap') {
        expect(boundary.frame).toMatchObject({
          reason: 'boot-change',
          bootId: oldBoot,
          nextBootId: newBoot,
        });
      }

      await publishSeq(pubA, TOPIC_BOOT_KNOWN, newBoot, 1);
      const headGap = await reader.nextFlow();
      const event = await reader.nextFlow();
      expect(headGap.kind).toBe('gap');
      if (headGap.kind === 'gap') {
        expect(headGap.frame).toMatchObject({
          reason: 'resume',
          bootId: newBoot,
          fromSeq: 0,
          toSeq: 0,
        });
      }
      expect(event.kind === 'event' && [event.frame.bootId, event.frame.seq]).toEqual([
        newBoot,
        1,
      ]);
    } finally {
      await reader.close();
    }
  });

  test('empty broker preserves boot-change on first new-boot event for ordered (queueDepth=1) and latest-wins', async () => {
    for (const topic of [TOPIC_BOOT_EMPTY_ORDERED, TOPIC_BOOT_EMPTY_LATEST]) {
      const oldBoot = crypto.randomUUID();
      const newBoot = crypto.randomUUID();
      const reader = new FeedReader(
        subSingle.subscribe({
          topic,
          resume: { bootId: oldBoot, afterSeq: 9 },
          lifecycle: true,
        }),
      );
      try {
        await reader.waitReady(['lane-a']);
        const emptyAnswer = await reader.nextFlow();
        expect(emptyAnswer.kind).toBe('gap');
        if (emptyAnswer.kind === 'gap') {
          expect(emptyAnswer.frame).toMatchObject({
            reason: 'resume',
            bootId: oldBoot,
            fromSeq: 9,
            toSeq: 9,
          });
        }

        await publishSeq(pubA, topic, newBoot, 0);
        const boundary = await reader.nextFlow();
        const firstNew = await reader.nextFlow();
        expect(boundary.kind).toBe('gap');
        if (boundary.kind === 'gap') {
          expect(boundary.frame).toMatchObject({
            reason: 'boot-change',
            bootId: oldBoot,
            nextBootId: newBoot,
          });
        }
        expect(
          firstNew.kind === 'event' && [firstNew.frame.bootId, firstNew.frame.seq],
        ).toEqual([newBoot, 0]);
      } finally {
        await reader.close();
      }
    }
  });

  test('empty broker receiving the same bootId emits no false boot-change (negative control)', async () => {
    const bootId = crypto.randomUUID();
    const reader = new FeedReader(
      subSingle.subscribe({
        topic: TOPIC_SAME_EMPTY,
        resume: { bootId, afterSeq: 9 },
        lifecycle: true,
      }),
    );
    try {
      await reader.waitReady(['lane-a']);
      const emptyAnswer = await reader.nextFlow();
      expect(emptyAnswer.kind).toBe('gap');
      if (emptyAnswer.kind === 'gap') {
        expect(emptyAnswer.frame).toMatchObject({
          reason: 'resume',
          bootId,
          fromSeq: 9,
          toSeq: 9,
        });
      }

      await publishSeq(pubA, TOPIC_SAME_EMPTY, bootId, 10);
      const tenth = await reader.nextFlow();
      expect(tenth.kind).toBe('event');
      if (tenth.kind === 'event')
        expect([tenth.frame.bootId, tenth.frame.seq]).toEqual([bootId, 10]);
    } finally {
      await reader.close();
    }
  });
});
