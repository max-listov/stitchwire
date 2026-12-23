import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type {
  EventError,
  EventFrame,
  EventGap,
} from '../packages/contracts/src/protocol/event.ts';
import type { BrokerHandle } from '../packages/runtime/src/broker/contracts.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import type { Agent } from '../packages/runtime/src/node/agent-contract.ts';
import type { EventDelivery } from '../packages/runtime/src/node/event-consumer.ts';
import { createAgent } from '../packages/runtime/src/node/multi-home-agent.ts';
import { brokerConfig, brokerLane, freePort, until } from './support.ts';

/**
 * A producer that owns one topic namespace, readers that may subscribe in it, and a real broker
 * between them. The producer's topics are a descriptor file the test rewrites, as an owner's
 * installer would; the broker learns each version through the producer's declaration.
 */

export const NAMESPACE = 'owner.producer.';
export const TOPIC = `${NAMESPACE}metrics`;
/** How often the declaration file is re-read here; a node polls every five seconds. */
const POLL_MS = 100;
const PRODUCER_TOKEN = 'p'.repeat(40);

const pendingFrames = new WeakMap<
  AsyncIterableIterator<EventDelivery>,
  Promise<IteratorResult<EventDelivery>>
>();

export type NextFrameOutcome =
  | { readonly kind: 'event'; readonly frame: EventFrame }
  | { readonly kind: 'gap'; readonly frame: EventGap }
  | { readonly kind: 'error'; readonly frame: EventError }
  | { readonly kind: 'eof' }
  | { readonly kind: 'timeout' };

export interface ExpectedDeliveredEvent {
  readonly topic: string;
  readonly bootId?: string;
  readonly seq: number;
  readonly data: string;
}

/** A cancellable deadline timer so early frame arrivals leave no dangling timers behind. */
function deadlineTimer(delayMs: number): {
  promise: Promise<'timeout'>;
  cancel: () => void;
} {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const promise = new Promise<'timeout'>((resolve) => {
    timer = setTimeout(() => resolve('timeout'), delayMs);
  });
  return {
    promise,
    cancel: () => {
      if (timer !== undefined) clearTimeout(timer);
    },
  };
}

/**
 * The next wire delivery (`event`, `gap`, or terminal `error`), end-of-feed (`eof`), or `timeout`
 * when none arrives within the monotonic `budgetMs` ceiling. A timed observation keeps its pending
 * read in `pendingFrames`: a timeout is not iterator cancellation, and the next call resumes the
 * same read without dropping frames.
 */
export async function nextFrame(
  subscription: AsyncIterableIterator<EventDelivery>,
  budgetMs: number,
): Promise<NextFrameOutcome> {
  const deadline = performance.now() + Math.max(0, budgetMs);
  for (;;) {
    const remaining = deadline - performance.now();
    if (remaining <= 0) return { kind: 'timeout' };
    const pending = pendingFrames.get(subscription) ?? subscription.next();
    pendingFrames.set(subscription, pending);
    const timer = deadlineTimer(Math.max(1, remaining));
    let next: IteratorResult<EventDelivery> | 'timeout';
    try {
      next = await Promise.race([pending, timer.promise]);
    } catch (error) {
      pendingFrames.delete(subscription);
      throw error;
    } finally {
      timer.cancel();
    }
    if (next === 'timeout') return { kind: 'timeout' };
    pendingFrames.delete(subscription);
    if (next.done) return { kind: 'eof' };
    if ('subscriptionState' in next.value) {
      // Skip lifecycle readiness edges (`opening`/`ready`): callers of `nextFrame` observe wire
      // deliveries (`event`, `gap`, terminal `error`) and end-of-feed rather than lane state edges.
      continue;
    }
    if ('seq' in next.value) return { kind: 'event', frame: next.value };
    if ('reason' in next.value) return { kind: 'gap', frame: next.value };
    if ('failure' in next.value) return { kind: 'error', frame: next.value };
    const unexpected: never = next.value;
    throw new Error(`unexpected event delivery: ${JSON.stringify(unexpected)}`);
  }
}

/**
 * Verifies that `nextFrame` delivered the exact expected event frame (decoding its base64 UTF-8
 * payload) and fails loudly on any non-event outcome (`error`, `gap`, `eof`, `timeout`) or field
 * mismatch.
 */
export function assertDeliveredEvent(
  outcome: NextFrameOutcome,
  expected: ExpectedDeliveredEvent,
): EventFrame {
  if (outcome.kind !== 'event') {
    const detail =
      outcome.kind === 'error'
        ? ` (topic=${outcome.frame.topic}, failure=${outcome.frame.failure}, refusal=${outcome.frame.refusal}, detail=${outcome.frame.detail})`
        : outcome.kind === 'gap'
          ? ` (topic=${outcome.frame.topic}, reason=${outcome.frame.reason}, seq=${outcome.frame.fromSeq}..${outcome.frame.toSeq})`
          : '';
    throw new Error(
      `expected delivered event for topic '${expected.topic}' seq=${expected.seq}, got '${outcome.kind}'${detail}`,
    );
  }
  const { frame } = outcome;
  if (frame.topic !== expected.topic) {
    throw new Error(`expected event topic '${expected.topic}', got '${frame.topic}'`);
  }
  if (expected.bootId !== undefined && frame.bootId !== expected.bootId) {
    throw new Error(`expected event bootId '${expected.bootId}', got '${frame.bootId}'`);
  }
  if (frame.seq !== expected.seq) {
    throw new Error(
      `expected event seq ${expected.seq} on '${expected.topic}', got ${frame.seq}`,
    );
  }
  if (frame.encoding !== 'base64') {
    throw new Error(
      `expected base64 event encoding on '${expected.topic}', got '${String(frame.encoding)}'`,
    );
  }
  const decoded = Buffer.from(frame.data, 'base64').toString('utf8');
  if (decoded !== expected.data) {
    throw new Error(
      `expected event payload '${expected.data}' on '${expected.topic}' seq=${expected.seq}, got '${decoded}'`,
    );
  }
  return frame;
}

export interface EventStand {
  readonly broker: BrokerHandle;
  readonly producer: Agent;
  /** The broker's port, for a test that speaks to the broker itself. */
  readonly port: number;
  /** The descriptor files the producer reads: the first is the one `describe` and `withdraw` write, the rest start empty. */
  readonly descriptors: readonly string[];
  /** Writes the producer's descriptor: its one topic, readable by `subscribers`, with `profile` as its profile. */
  describe(subscribers: string[], profile?: Record<string, unknown>): void;
  /** Replaces the topic with another one in the descriptor: the producer stops declaring `TOPIC`. */
  withdraw(): void;
  /** The token of a reader of this stand, for a test that connects as that node by itself. */
  token(nodeId: string): string;
  /** A reader node that may subscribe in the namespace. */
  reader(nodeId: string, admission?: Record<string, unknown>): Agent;
  /** Waits until the producer's newest declaration, made after `after`, was accepted by the broker. */
  declared(after: string): Promise<boolean>;
  /** The time of the producer's newest declaration answer, to pass to `declared` after an edit. */
  declaredAt(): Promise<string>;
  /** Publishes one event of the topic. */
  publish(bootId: string, seq: number): ReturnType<Agent['publishEvent']>;
  stop(): Promise<void>;
}

/** `extraDescriptors` is how many more descriptor files the producer reads beside the first. */
export async function startEventStand(
  readers: readonly string[],
  extraDescriptors = 0,
): Promise<EventStand> {
  const root = mkdtempSync(join(tmpdir(), 'wire-event-stand-'));
  const port = freePort();
  const tokens: Record<string, string> = { producer: PRODUCER_TOKEN };
  for (const name of readers) tokens[name] = name.padEnd(40, 'r').slice(0, 40);
  const broker = await startBroker(
    brokerConfig(tokens, {
      port,
      capabilities: {
        producer: [{ operation: 'publish', targets: ['producer'] }],
        ...Object.fromEntries(
          readers.map((name) => [
            name,
            [{ operation: 'subscribe' as const, targets: ['producer'] }],
          ]),
        ),
      },
      topicNamespaces: {
        [NAMESPACE]: { producer: 'producer', subscribers: [...readers], maxTopics: 3 },
      },
    }),
  );
  const descriptor = join(root, 'descriptor.json');
  const describe: EventStand['describe'] = (subscribers, profile = {}) =>
    writeFileSync(
      descriptor,
      JSON.stringify({
        topics: { [TOPIC]: { delivery: 'ordered', subscribers, ...profile } },
      }),
    );
  describe([...readers]);
  const descriptors = [descriptor];
  for (let index = 1; index <= extraDescriptors; index += 1) {
    const extra = join(root, `descriptor-${index}.json`);
    writeFileSync(extra, JSON.stringify({ topics: {} }));
    descriptors.push(extra);
  }
  const producer = createAgent(
    NodeConfigSchema.parse({
      nodeId: 'producer',
      brokers: brokerLane(port, PRODUCER_TOKEN),
      events: { namespaces: { publish: [NAMESPACE] }, descriptors },
    }),
    undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    { declarationPollMs: POLL_MS },
  );
  const agents: Agent[] = [producer];
  const declaredAt = async () =>
    (await producer.status()).events.declarations.lanes[0]?.declaredAt ?? '';
  return {
    broker,
    producer,
    port,
    descriptors,
    describe,
    withdraw: () =>
      writeFileSync(
        descriptor,
        JSON.stringify({
          topics: {
            [`${NAMESPACE}other`]: { delivery: 'ordered', subscribers: [...readers] },
          },
        }),
      ),
    token: (nodeId) => {
      const token = tokens[nodeId];
      if (token === undefined) throw new Error(`'${nodeId}' is not a node of this stand`);
      return token;
    },
    reader: (nodeId, admission = {}) => {
      const token = tokens[nodeId];
      if (token === undefined)
        throw new Error(`'${nodeId}' is not a reader of this stand`);
      const agent = createAgent(
        NodeConfigSchema.parse({
          nodeId,
          brokers: brokerLane(port, token),
          events: { namespaces: { subscribe: [NAMESPACE] } },
          admission,
        }),
      );
      agents.push(agent);
      return agent;
    },
    declaredAt,
    declared: (after) =>
      until(async () => {
        const answer = (await producer.status()).events.declarations.lanes[0];
        return answer !== undefined && answer.declaredAt > after;
      }),
    publish: (bootId, seq) =>
      producer.publishEvent({
        topic: TOPIC,
        bootId,
        seq,
        observedAt: null,
        cursor: null,
        data: `event-${seq}`,
      }),
    stop: async () => {
      await Promise.all(agents.map((agent) => agent.stop()));
      await broker.stop();
      rmSync(root, { recursive: true, force: true });
    },
  };
}
