import { afterAll, beforeAll, expect, spyOn, test } from 'bun:test';
import { chmodSync } from 'node:fs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import {
  createServiceFetch,
  createWireClient,
  decodeWireData,
  WireServiceError,
} from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import type {
  ServiceDescriptor,
  ServiceGrant,
} from '../packages/contracts/src/service/policy-schema.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { Agent, AgentHandle } from '../packages/runtime/src/node/agent-contract.ts';
import { EventSubscriptions } from '../packages/runtime/src/node/event-subscriptions.ts';
import { LOCAL_STREAM_CONSUMER_LIMIT_DETAIL } from '../packages/runtime/src/node/lane-stream.ts';
import { createAgent } from '../packages/runtime/src/node/multi-home-agent.ts';
import { ServiceLane } from '../packages/runtime/src/service/lane.ts';
import { fieldsOf, instanceOf } from './narrow.ts';
import { brokerConfig, freePort, until, waitConnected } from './support.ts';

const ChunkRequestSchema = z.looseObject({
  chunks: z.number().optional(),
  chunkBytes: z.number().optional(),
});

/**
 * Verifies local self-loopback for `service-stream`: a serving node streaming a service on itself
 * runs through its local `ServiceExecutor` and `StreamConsumer` without touching a broker, while
 * preserving `serves: false`, profile-stream separation, grants, socket privacy, limits, shared
 * consumer/producer admission slots, backpressure, cancellation and synchronous shutdown drain.
 */

const STREAM_LIMITS = { requestBytes: 1024, responseBytes: 256 * 1024, timeoutMs: 5_000 };
const SMALL_LIMITS = { requestBytes: 1024, responseBytes: 8, timeoutMs: 5_000 };

const descriptor: ServiceDescriptor = {
  service: 'example.feed',
  revision: '2',
  maxInflight: 8,
  operations: [
    {
      id: 'items.stream',
      path: '/feed/items',
      effect: 'read',
      limits: STREAM_LIMITS,
      response: { kind: 'stream' },
    },
    {
      id: 'items.small',
      path: '/feed/small',
      effect: 'read',
      limits: SMALL_LIMITS,
      response: { kind: 'stream' },
    },
    {
      id: 'items.slow-open',
      path: '/feed/slow-open',
      effect: 'read',
      limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 250 },
      response: { kind: 'stream' },
    },
    {
      id: 'items.hold-open',
      path: '/feed/hold-open',
      effect: 'read',
      limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5_000 },
      response: { kind: 'stream' },
    },
    {
      id: 'items.burst',
      path: '/feed/burst',
      effect: 'read',
      limits: STREAM_LIMITS,
      response: { kind: 'stream' },
    },
    {
      id: 'items.slow-body',
      path: '/feed/slow-body',
      effect: 'read',
      limits: STREAM_LIMITS,
      response: { kind: 'stream' },
    },
    {
      id: 'items.write',
      path: '/feed/write',
      effect: 'write',
      limits: STREAM_LIMITS,
      response: { kind: 'stream' },
    },
    {
      id: 'items.unary',
      path: '/feed/unary',
      effect: 'read',
      limits: { requestBytes: 1024, responseBytes: 1024, timeoutMs: 5_000 },
      response: { kind: 'unary' },
    },
  ],
};

/** Unreachable loopback endpoint: any successful answer proves no broker was contacted. */
const deadBroker = { id: 'nowhere', url: 'https://127.0.0.1:1/', token: 'x'.repeat(40) };
const encoder = new TextEncoder();
const decoder = new TextDecoder();

let root: string;
let ownerSocket: string;
let worldSocket: string;
let descriptorPath: string;
let ownerServer: ReturnType<typeof Bun.serve>;
let worldServer: ReturnType<typeof Bun.serve>;
let doorAgent: AgentHandle;
let doorClient: ReturnType<typeof createWireClient>;
let doorFetch: ReturnType<typeof createServiceFetch>;
const extraAgents: Agent[] = [];
const extraHandles: AgentHandle[] = [];

let ownerCalls = 0;
let holdOpenStarted = Promise.withResolvers<void>();
let holdOpenAborted = Promise.withResolvers<void>();
let holdBodyStarted = Promise.withResolvers<void>();
let holdBodyCancelled = Promise.withResolvers<void>();
let burstCancelled = Promise.withResolvers<void>();
let worldCalls = 0;

function readGrant(nodeId: string, service = 'example.feed'): ServiceGrant {
  return {
    caller: nodeId,
    target: nodeId,
    service,
    scope: { kind: 'service-read' },
  };
}

function bindingFor(
  socketPath: string,
  service = 'example.feed',
  customDescriptor = descriptorPath,
) {
  return {
    service,
    descriptorPath: customDescriptor,
    socketPath,
    endpointPath: '/invoke',
    maxInflight: 8,
    limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5_000 },
    streamLimits: { responseBytes: 256 * 1024, lifetimeMs: 5_000 },
  };
}

beforeAll(async () => {
  root = await mkdtemp(join(tmpdir(), 'wire-service-stream-loopback-'));
  ownerSocket = join(root, 'owner.sock');
  worldSocket = join(root, 'world.sock');
  descriptorPath = join(root, 'descriptor.json');
  await writeFile(descriptorPath, JSON.stringify(descriptor));

  ownerServer = bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      fetch: createServiceIngress({
        descriptor,
        handler: async (request) => {
          ownerCalls += 1;
          const { pathname } = new URL(request.url);
          const body = await request.text();
          if (pathname === '/feed/unary') {
            return Response.json({ ok: true });
          }
          if (pathname === '/feed/small') {
            return new Response('0123456789overflow', {
              headers: { 'content-type': 'application/octet-stream' },
            });
          }
          if (pathname === '/feed/slow-open' || pathname === '/feed/hold-open') {
            holdOpenStarted.resolve();
            await new Promise<void>((resolve) => {
              request.signal.addEventListener(
                'abort',
                () => {
                  holdOpenAborted.resolve();
                  resolve();
                },
                { once: true },
              );
            });
            return new Response('late', { headers: { 'content-type': 'text/plain' } });
          }
          if (pathname === '/feed/burst') {
            // Immediately pushes 128 KiB (> 4× the 32 KiB consumer buffer) so a paused reader
            // deterministically exhausts credit and triggers `slow-consumer` -> owner `cancel()`.
            const block = encoder.encode('b'.repeat(16 * 1024));
            return new Response(
              new ReadableStream<Uint8Array>({
                start(controller) {
                  for (let index = 0; index < 8; index += 1) controller.enqueue(block);
                },
                cancel() {
                  burstCancelled.resolve();
                },
              }),
              { headers: { 'content-type': 'application/octet-stream' } },
            );
          }
          if (pathname === '/feed/slow-body') {
            return new Response(
              new ReadableStream<Uint8Array>({
                start(controller) {
                  controller.enqueue(encoder.encode('first-chunk\n'));
                  holdBodyStarted.resolve();
                },
                cancel() {
                  holdBodyCancelled.resolve();
                },
              }),
              { headers: { 'content-type': 'application/x-ndjson' } },
            );
          }
          if (pathname === '/feed/items') {
            const parsed = ChunkRequestSchema.parse(JSON.parse(body || '{}'));
            const chunks = parsed.chunks ?? 3;
            const chunkBytes = parsed.chunkBytes ?? 16;
            const payload = 'a'.repeat(chunkBytes);
            return new Response(
              new ReadableStream<Uint8Array>({
                async start(controller) {
                  for (let index = 0; index < chunks; index += 1) {
                    controller.enqueue(encoder.encode(`${index}:${payload}\n`));
                    await Bun.sleep(0);
                  }
                  controller.close();
                },
              }),
              { headers: { 'content-type': 'application/x-ndjson' } },
            );
          }
          return new Response('not-found', { status: 404 });
        },
      }),
    }),
  );

  worldServer = bindUnixSocket({ path: worldSocket, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      fetch: () => {
        worldCalls += 1;
        return new Response('unsafe');
      },
    }),
  );
  chmodSync(worldSocket, 0o666);

  const worldDescriptorPath = join(root, 'world-descriptor.json');
  await writeFile(
    worldDescriptorPath,
    JSON.stringify({ ...descriptor, service: 'example.world' }),
  );

  const doorSocket = join(root, 'door.sock');
  doorAgent = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      serves: true,
      brokers: [deadBroker],
      agentSocket: doorSocket,
      streams: {
        echo: {
          bin: '/usr/bin/printf',
          argv: ['self-profile'],
          callerArgs: { mode: 'none' },
          stdin: { mode: 'none' },
        },
      },
      admission: {
        maxStreamBufferedBytes: 32 * 1024,
        maxStreamConsumers: 4,
        maxStreamProducers: 4,
      },
      services: {
        bindings: [
          bindingFor(ownerSocket),
          bindingFor(worldSocket, 'example.world', worldDescriptorPath),
        ],
        grants: [readGrant('worker'), readGrant('worker', 'example.world')],
      },
    }),
  );
  doorClient = createWireClient({ socketPath: doorSocket });
  doorFetch = createServiceFetch(doorClient, {
    to: 'worker',
    baseUrl: 'http://service.local',
    descriptor,
  });
});

afterAll(async () => {
  doorClient?.close();
  await Promise.all([
    ...extraAgents.map((agent) => agent.stop()),
    ...extraHandles.map((handle) => handle.stop()),
    doorAgent?.stop(),
  ]);
  ownerServer?.stop(true);
  worldServer?.stop(true);
  await rm(root, { recursive: true, force: true });
});

test('service-stream self-loopback works through createWireClient and createServiceFetch with dead broker', async () => {
  const seenSeq: number[] = [];
  const parts: string[] = [];
  let ended = false;
  const feed = await doorClient.stream({
    to: 'worker',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.stream',
      payload: JSON.stringify({ chunks: 4, chunkBytes: 12 }),
    },
    timeoutMs: 4_000,
  });
  for await (const item of feed) {
    if (item.kind === 'chunk') {
      seenSeq.push(item.frame.seq);
      parts.push(decoder.decode(decodeWireData(item.frame)));
    } else if (item.kind === 'end') {
      ended = true;
      expect(item.frame.reason).toBe('completed');
    } else {
      throw new Error(`unexpected stream error: ${item.frame.detail}`);
    }
  }
  expect(ended).toBe(true);
  expect(seenSeq).toEqual(seenSeq.map((_, i) => i));
  expect(parts.join('')).toContain('0:aaaaaaaaaaaa\n');
  expect(parts.join('')).toContain('3:aaaaaaaaaaaa\n');

  // Verify through `createServiceFetch` as well — including multi-window backpressure replenishment
  // (128 KiB exceeds 4× the 32 KiB `maxStreamBufferedBytes` buffer).
  const response = await doorFetch('http://service.local/feed/items', {
    method: 'POST',
    body: JSON.stringify({ chunks: 64, chunkBytes: 2048 }),
  });
  expect(response.ok).toBe(true);
  const text = await response.text();
  expect(Buffer.byteLength(text)).toBeGreaterThan(128 * 1024);
  expect(text).toContain('63:');
});

test('serves: false and self-addressed profile streams do NOT shortcut locally', async () => {
  const before = ownerCalls;
  const nonServing = createAgent(
    NodeConfigSchema.parse({
      nodeId: 'caller-only',
      serves: false,
      brokers: [deadBroker],
      services: {
        bindings: [bindingFor(ownerSocket)],
        grants: [readGrant('caller-only')],
      },
    }),
  );
  extraAgents.push(nonServing);
  const nonServingEvents = [];
  for await (const event of nonServing.openStream({
    to: 'caller-only',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.stream',
      payload: '{}',
    },
    timeoutMs: 250,
  })) {
    nonServingEvents.push(event);
  }
  expect(nonServingEvents).toHaveLength(1);
  expect(nonServingEvents[0]).toMatchObject({
    failure: 'transport',
    transportCause: 'no-connected-lane',
  });
  expect(ownerCalls).toBe(before);

  // Remote service target on a serving node must NOT shortcut locally.
  const remoteServiceFeed = await doorClient.stream({
    to: 'somewhere-else',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.stream',
      payload: '{}',
    },
    timeoutMs: 1_000,
  });
  const remoteServiceItems = [];
  for await (const item of remoteServiceFeed) remoteServiceItems.push(item);
  expect(remoteServiceItems).toHaveLength(1);
  expect(remoteServiceItems[0]).toMatchObject({
    kind: 'error',
    frame: { failure: 'transport', transportCause: 'no-connected-lane' },
  });
  expect(ownerCalls).toBe(before);

  // Profile streams addressed to self must still go through a broker because capabilities live there.
  const profileFeed = await doorClient.stream({
    to: 'worker',
    profile: 'echo',
    args: [],
    stdin: null,
    cursor: null,
    timeoutMs: 1_000,
  });
  const profileItems = [];
  for await (const item of profileFeed) profileItems.push(item);
  expect(profileItems).toHaveLength(1);
  expect(profileItems[0]).toMatchObject({
    kind: 'error',
    frame: { failure: 'transport', transportCause: 'no-connected-lane' },
  });
});

test('policy, revision, operation kind, socket privacy, responseBytes and timeout parity match broker path', async () => {
  const before = ownerCalls;

  // Missing write grant → denied, not-dispatched, owner untouched.
  let deniedError: unknown;
  try {
    const res = await doorFetch('http://service.local/feed/write', {
      method: 'POST',
      body: '{}',
    });
    await res.text();
  } catch (error) {
    deniedError = error;
  }
  expect(deniedError).toBeInstanceOf(WireServiceError);
  expect(instanceOf(WireServiceError, deniedError).outcome.code).toBe('denied');
  expect(instanceOf(WireServiceError, deniedError).delivery).toBe('not-dispatched');

  // Wrong revision → unsupported, not-dispatched.
  const wrongRevisionFetch = createServiceFetch(doorClient, {
    to: 'worker',
    baseUrl: 'http://service.local',
    descriptor: { ...descriptor, revision: '99' },
  });
  let revError: unknown;
  try {
    const res = await wrongRevisionFetch('http://service.local/feed/items', {
      method: 'POST',
      body: '{}',
    });
    await res.text();
  } catch (error) {
    revError = error;
  }
  expect(revError).toBeInstanceOf(WireServiceError);
  expect(instanceOf(WireServiceError, revError).outcome.code).toBe('denied');
  expect(instanceOf(WireServiceError, revError).detail).toBe(
    'service stream unsupported',
  );
  expect(instanceOf(WireServiceError, revError).delivery).toBe('not-dispatched');

  // Unary operation requested via stream → unsupported, not-dispatched.
  const unaryFeed = await doorClient.stream({
    to: 'worker',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.unary',
      payload: '{}',
    },
    timeoutMs: 3_000,
  });
  const unaryItems = [];
  for await (const item of unaryFeed) unaryItems.push(item);
  expect(unaryItems[0]).toMatchObject({
    kind: 'error',
    frame: {
      failure: 'denied',
      refusal: 'request',
      detail: 'service stream invalid-request',
    },
  });

  // Timeout exceeding declared operation limit → rejected pre-dispatch.
  const overTimeoutFeed = await doorClient.stream({
    to: 'worker',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.slow-open',
      payload: '{}',
    },
    timeoutMs: 10_000,
  });
  const overTimeoutItems = [];
  for await (const item of overTimeoutFeed) overTimeoutItems.push(item);
  expect(overTimeoutItems[0]).toMatchObject({
    kind: 'error',
    frame: { refusal: 'request' },
  });

  // World-accessible owner socket (0o666) → refused before dispatching to owner.
  const worldFeed = await doorClient.stream({
    to: 'worker',
    source: {
      kind: 'service',
      service: 'example.world',
      revision: '2',
      operation: 'items.stream',
      payload: '{}',
    },
    timeoutMs: 3_000,
  });
  const worldItems = [];
  for await (const item of worldFeed) worldItems.push(item);
  expect(worldItems[0]).toMatchObject({
    kind: 'error',
    frame: { failure: 'denied', refusal: 'policy' },
  });
  expect(worldCalls).toBe(0);
  expect(ownerCalls).toBe(before);

  // Exceeding `responseBytes` after owner invocation → invalid-response + delivery: unknown.
  let limitError: unknown;
  try {
    const res = await doorFetch('http://service.local/feed/small', {
      method: 'POST',
      body: '{}',
    });
    await res.text();
  } catch (error) {
    limitError = error;
  }
  expect(limitError).toBeInstanceOf(WireServiceError);
  expect(instanceOf(WireServiceError, limitError).outcome.code).toBe('invalid-response');
  expect(instanceOf(WireServiceError, limitError).delivery).toBe('unknown');

  // Opening timeout (stalled before headers) and post-headers stream lifetime timeout.
  const timeoutAgent = createAgent(
    NodeConfigSchema.parse({
      nodeId: 'timeout-worker',
      serves: true,
      brokers: [deadBroker],
      services: {
        bindings: [bindingFor(ownerSocket)],
        grants: [readGrant('timeout-worker')],
      },
    }),
  );
  extraAgents.push(timeoutAgent);
  holdOpenStarted = Promise.withResolvers<void>();
  holdOpenAborted = Promise.withResolvers<void>();
  const openTimeoutItems = [];
  for await (const item of timeoutAgent.openStream({
    to: 'timeout-worker',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.slow-open',
      payload: '{}',
    },
    timeoutMs: 250,
  })) {
    openTimeoutItems.push(item);
  }
  expect(openTimeoutItems[0]).toMatchObject({
    failure: 'timeout',
    detail: 'service stream timeout',
  });
  await holdOpenAborted.promise;

  // Post-headers stream lifetime timeout.
  holdBodyStarted = Promise.withResolvers<void>();
  holdBodyCancelled = Promise.withResolvers<void>();
  const bodyTimeoutItems = [];
  for await (const item of timeoutAgent.openStream({
    to: 'timeout-worker',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.slow-body',
      payload: '{}',
    },
    timeoutMs: 200,
  })) {
    bodyTimeoutItems.push(item);
  }
  expect(bodyTimeoutItems.some((item) => 'seq' in item)).toBe(true);
  expect(bodyTimeoutItems.at(-1)).toMatchObject({ reason: 'timeout' });
  await holdBodyCancelled.promise;
});

test('early consumer return cancels owner stream and releases admission slots; slow-consumer fires boundedly', async () => {
  holdBodyStarted = Promise.withResolvers<void>();
  holdBodyCancelled = Promise.withResolvers<void>();
  const slowAgent = createAgent(
    NodeConfigSchema.parse({
      nodeId: 'slow-reader',
      serves: true,
      brokers: [deadBroker],
      admission: {
        maxStreamBufferedBytes: 32 * 1024,
        maxStreamConsumers: 1,
        maxStreamProducers: 1,
      },
      services: {
        bindings: [bindingFor(ownerSocket)],
        grants: [readGrant('slow-reader')],
      },
    }),
    undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    { streamSlowConsumerTimeoutMs: 150 },
  );
  extraAgents.push(slowAgent);

  // Early `return()` cancels owner HTTP stream and frees both consumer & producer slots.
  const iter = slowAgent.openStream({
    to: 'slow-reader',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.slow-body',
      payload: '{}',
    },
    timeoutMs: 4_000,
  });
  const first = await iter.next();
  expect(first.done).toBe(false);
  expect(first.value && 'seq' in first.value).toBe(true);
  await holdBodyStarted.promise;
  await iter.return?.();

  // `iter.return()` awaited `active.done`, so BOTH consumer & producer slots are already free
  // BEFORE checking `holdBodyCancelled` — opening the next stream immediately must not hit capacity!
  burstCancelled = Promise.withResolvers<void>();
  const stalled = slowAgent.openStream({
    to: 'slow-reader',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.burst',
      payload: '{}',
    },
    timeoutMs: 4_000,
  });
  await holdBodyCancelled.promise;
  // Wait on the real owner stream cancellation (no fixed sleep) proving the producer's slow-consumer
  // credit ceiling fired and cancelled the owner HTTP stream while the consumer remained paused.
  await burstCancelled.promise;
  const events = [];
  for await (const event of stalled) events.push(event);
  expect(events.at(-1)).toMatchObject({ reason: 'slow-consumer' });

  // After slow-consumer termination, slots are clean and a normal call succeeds.
  const okIter = slowAgent.openStream({
    to: 'slow-reader',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.stream',
      payload: JSON.stringify({ chunks: 1, chunkBytes: 8 }),
    },
    timeoutMs: 4_000,
  });
  const okEvents = [];
  for await (const event of okIter) okEvents.push(event);
  expect(okEvents.at(-1)).toMatchObject({ reason: 'completed' });
});

test('maxStreamConsumers is shared with remote broker lanes and maxStreams refusal does not leak consumer slot', async () => {
  // 1. maxStreams refusal releases the acquired consumer slot immediately.
  holdBodyStarted = Promise.withResolvers<void>();
  holdBodyCancelled = Promise.withResolvers<void>();
  const producerCapAgent = createAgent(
    NodeConfigSchema.parse({
      nodeId: 'cap-node',
      serves: true,
      brokers: [deadBroker],
      admission: { maxStreamConsumers: 2, maxStreamProducers: 1 },
      services: { bindings: [bindingFor(ownerSocket)], grants: [readGrant('cap-node')] },
    }),
  );
  extraAgents.push(producerCapAgent);
  const held = producerCapAgent.openStream({
    to: 'cap-node',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.slow-body',
      payload: '{}',
    },
    timeoutMs: 4_000,
  });
  expect((await held.next()).done).toBe(false);
  // Two consecutive attempts hit producer `maxStreams = 1` refusal while `held` stays open —
  // proving consumer slot 2 is never leaked (otherwise attempt 2 would hit consumer capacity).
  for (let attempt = 0; attempt < 2; attempt += 1) {
    const refusedEvents = [];
    for await (const event of producerCapAgent.openStream({
      to: 'cap-node',
      source: {
        kind: 'service',
        service: 'example.feed',
        revision: '2',
        operation: 'items.stream',
        payload: JSON.stringify({ chunks: 1, chunkBytes: 4 }),
      },
      timeoutMs: 4_000,
    })) {
      refusedEvents.push(event);
    }
    expect(refusedEvents[0]).toMatchObject({ refusal: 'capacity', reason: 'limit' });
    expect(fieldsOf(refusedEvents[0]).detail).not.toBe(
      LOCAL_STREAM_CONSUMER_LIMIT_DETAIL,
    );
  }
  await held.return?.();
  await holdBodyCancelled.promise;
  // Both consumer slots must now be free (open 1 + finish cleanly).
  const afterRefusal = [];
  for await (const event of producerCapAgent.openStream({
    to: 'cap-node',
    source: {
      kind: 'service',
      service: 'example.feed',
      revision: '2',
      operation: 'items.stream',
      payload: JSON.stringify({ chunks: 1, chunkBytes: 4 }),
    },
    timeoutMs: 4_000,
  })) {
    afterRefusal.push(event);
  }
  expect(afterRefusal.at(-1)).toMatchObject({ reason: 'completed' });

  // 2. Shared `maxStreamConsumers: 1` across remote broker lane and local service-stream loopback.
  const port = freePort();
  const tokenA = 'a'.repeat(40);
  const tokenB = 'b'.repeat(40);
  const broker = await startBroker(
    brokerConfig(
      { caller: tokenA, peer: tokenB },
      {
        port,
        auditPath: join(root, 'shared-slots-audit.jsonl'),
        capabilities: { caller: [{ operation: 'stream', targets: ['peer'] }] },
      },
    ),
  );
  const peer = createAgent(
    NodeConfigSchema.parse({
      nodeId: 'peer',
      serves: true,
      brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenB }],
      streams: {
        hold: {
          bin: '/bin/sh',
          argv: ['-c', 'printf "tick\\n"; sleep 30'],
          callerArgs: { mode: 'none' },
          stdin: { mode: 'none' },
        },
      },
    }),
  );
  const caller = createAgent(
    NodeConfigSchema.parse({
      nodeId: 'caller',
      serves: true,
      brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: tokenA }],
      admission: { maxStreamConsumers: 1, maxStreamProducers: 4 },
      services: { bindings: [bindingFor(ownerSocket)], grants: [readGrant('caller')] },
    }),
  );
  try {
    await Promise.all([waitConnected(peer), waitConnected(caller)]);
    await until(
      () =>
        caller.status().then((s) => s.nodes.some((n) => n.nodeId === 'peer' && n.online)),
      4_000,
    );
    const remote = caller.openStream({
      to: 'peer',
      profile: 'hold',
      args: [],
      stdin: null,
      cursor: null,
      timeoutMs: 10_000,
    });
    const remoteFirst = await remote.next();
    expect(remoteFirst.done).toBe(false);
    // Remote stream holds the single consumer slot → loopback stream must hit consumer capacity!
    const localRefused = [];
    for await (const event of caller.openStream({
      to: 'caller',
      source: {
        kind: 'service',
        service: 'example.feed',
        revision: '2',
        operation: 'items.stream',
        payload: JSON.stringify({ chunks: 1, chunkBytes: 4 }),
      },
      timeoutMs: 4_000,
    })) {
      localRefused.push(event);
    }
    expect(localRefused[0]).toMatchObject({ refusal: 'capacity', reason: 'limit' });
    await remote.return?.();
    // Slot released → loopback now succeeds.
    const localOk = [];
    for await (const event of caller.openStream({
      to: 'caller',
      source: {
        kind: 'service',
        service: 'example.feed',
        revision: '2',
        operation: 'items.stream',
        payload: JSON.stringify({ chunks: 1, chunkBytes: 4 }),
      },
      timeoutMs: 4_000,
    })) {
      localOk.push(event);
    }
    expect(localOk.at(-1)).toMatchObject({ reason: 'completed' });
  } finally {
    await Promise.all([caller.stop(), peer.stop()]);
    await broker.stop();
  }
});

test('drainLocal synchronously cancels active loopback streams and refuses post-drain opens as not-dispatched', async () => {
  holdOpenStarted = Promise.withResolvers<void>();
  holdOpenAborted = Promise.withResolvers<void>();
  holdBodyStarted = Promise.withResolvers<void>();
  holdBodyCancelled = Promise.withResolvers<void>();
  const drainSocket = join(root, 'drain-door.sock');
  const agent = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'drain-node',
      serves: true,
      brokers: [deadBroker],
      agentSocket: drainSocket,
      admission: {
        maxStreamBufferedBytes: 32 * 1024,
        maxStreamConsumers: 4,
        maxStreamProducers: 4,
      },
      services: {
        bindings: [bindingFor(ownerSocket)],
        grants: [readGrant('drain-node')],
      },
    }),
  );
  const drainClient = createWireClient({ socketPath: drainSocket });
  const drainFetch = createServiceFetch(drainClient, {
    to: 'drain-node',
    baseUrl: 'http://service.local',
    descriptor,
  });
  const held = Promise.withResolvers<void>();
  const entered = Promise.withResolvers<void>();
  const disconnect = spyOn(ServiceLane.prototype, 'disconnect');
  const subscriptions = spyOn(EventSubscriptions.prototype, 'drain').mockImplementation(
    async () => {
      entered.resolve();
      await held.promise;
    },
  );
  try {
    // 1. Pre-headers hung loopback stream (`items.hold-open` has a 5 s ceiling so drain wins deterministically).
    const preHeaders = agent.openStream({
      to: 'drain-node',
      source: {
        kind: 'service',
        service: 'example.feed',
        revision: '2',
        operation: 'items.hold-open',
        payload: '{}',
      },
      timeoutMs: 5_000,
    });
    // 2. Active mid-stream loopback with paused reader (never reads past chunk 0).
    const midStream = agent.openStream({
      to: 'drain-node',
      source: {
        kind: 'service',
        service: 'example.feed',
        revision: '2',
        operation: 'items.slow-body',
        payload: '{}',
      },
      timeoutMs: 4_000,
    });
    await Promise.all([holdOpenStarted.promise, holdBodyStarted.promise]);
    const drained = agent.drainLocal();
    await entered.promise;
    expect(disconnect).toHaveBeenCalledWith('agent-shutdown');

    // Both active streams receive terminal disconnect errors immediately without waiting for slowConsumerTimeoutMs.
    const preEvents = [];
    for await (const event of preHeaders) preEvents.push(event);
    expect(preEvents.at(-1)).toMatchObject({
      reason: 'disconnect',
      transportCause: 'lane-lost-after-dispatch',
    });

    const midEvents = [];
    for await (const event of midStream) midEvents.push(event);
    expect(midEvents.at(-1)).toMatchObject({
      reason: 'disconnect',
      transportCause: 'lane-lost-after-dispatch',
    });

    await Promise.all([holdOpenAborted.promise, holdBodyCancelled.promise]);
    held.resolve();
    await drained;

    // A new loopback stream opened AFTER `drainLocal()` never dispatches to the owner and reports
    // `no-connected-lane` (`delivery: 'not-dispatched'` through `createServiceFetch`).
    const ownerCallsBeforePostDrain = ownerCalls;
    const postDrainEvents = [];
    for await (const event of agent.openStream({
      to: 'drain-node',
      source: {
        kind: 'service',
        service: 'example.feed',
        revision: '2',
        operation: 'items.stream',
        payload: '{}',
      },
      timeoutMs: 4_000,
    })) {
      postDrainEvents.push(event);
    }
    expect(postDrainEvents).toHaveLength(1);
    expect(postDrainEvents[0]).toMatchObject({
      failure: 'transport',
      transportCause: 'no-connected-lane',
      reason: 'disconnect',
    });

    let postDrainFetchError: unknown;
    try {
      const response = await drainFetch('http://service.local/feed/items', {
        method: 'POST',
        body: '{}',
      });
      await response.text();
    } catch (error) {
      postDrainFetchError = error;
    }
    expect(postDrainFetchError).toBeInstanceOf(WireServiceError);
    expect(instanceOf(WireServiceError, postDrainFetchError).delivery).toBe(
      'not-dispatched',
    );
    expect(ownerCalls).toBe(ownerCallsBeforePostDrain);
  } finally {
    held.resolve();
    drainClient.close();
    subscriptions.mockRestore();
    disconnect.mockRestore();
    await agent.stop();
  }
});
