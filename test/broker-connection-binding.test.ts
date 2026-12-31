import { afterAll, afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { createRealtimeClient } from 'stitchkit';
import type {
  EventDeliveryAck,
  EventFrame,
  EventPublish,
} from '../packages/contracts/src/protocol/event.ts';
import { WIRE_PROTOCOL_VERSION } from '../packages/contracts/src/protocol/protocol-version.ts';
import type { Invocation, Result } from '../packages/contracts/src/protocol/rpc.ts';
import {
  type StreamCancel,
  type StreamChunk,
  StreamChunkSchema,
  type StreamEnd,
  type StreamError,
  type StreamInvoke,
  type StreamOpen,
  type StreamWindow,
} from '../packages/contracts/src/protocol/stream.ts';
import { wireContract } from '../packages/contracts/src/realtime-contract.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { loadLanePeer } from '../packages/runtime/src/transport/lane-peer.ts';
import { RAW_REQUEST_TIMEOUT_MS } from './raw-lane.ts';
import { brokerConfig, brokerHealth, freePort, settle, until } from './support.ts';

/**
 * In-flight RPC answers, stream frames, and event unsubscribes are bound to the exact Socket.IO
 * connection (`socketId`) that owns them, not merely to `nodeId`. Two simultaneous authenticated
 * connections of the same node must never answer, mutate, cancel, or close each other's work.
 */

const TOKENS = { caller: 'a'.repeat(40), target: 'b'.repeat(40) } as const;
const TOPIC = 'test.connection-binding';
const TIMEOUT = { timeoutMs: RAW_REQUEST_TIMEOUT_MS };

type WireClient = ReturnType<
  typeof createRealtimeClient<
    typeof wireContract.serverToClient,
    typeof wireContract.clientToServer
  >
>;
type Lane = { client: WireClient; close: () => void };

let port = 0;
let broker: Awaited<ReturnType<typeof startBroker>>;
const openLanes: Lane[] = [];

async function connectLane(nodeId: keyof typeof TOKENS, serves: boolean): Promise<Lane> {
  const client = createRealtimeClient(wireContract, {
    url: `http://127.0.0.1:${port}`,
    peers: { client: loadLanePeer },
    auth: () => ({
      nodeId,
      token: TOKENS[nodeId],
      serves,
      version: RELEASE_VERSION,
      protocolVersion: WIRE_PROTOCOL_VERSION,
    }),
    withCredentials: false,
    transports: ['websocket'],
  });
  client.connect();
  if (!(await until(() => client.connected)))
    throw new Error(`lane '${nodeId}' never connected`);
  const lane: Lane = { client, close: () => client.disconnect() };
  openLanes.push(lane);
  return lane;
}

function collectStreamEvents(lane: Lane) {
  const seen: {
    invokes: StreamInvoke[];
    windows: StreamWindow[];
    chunks: StreamChunk[];
    ends: StreamEnd[];
    errors: StreamError[];
    cancels: StreamCancel[];
  } = { invokes: [], windows: [], chunks: [], ends: [], errors: [], cancels: [] };
  lane.client.on('stream:invoke', (frame) => seen.invokes.push(frame));
  lane.client.on('stream:window', (frame) => seen.windows.push(frame));
  lane.client.on('stream:chunk', (frame) => seen.chunks.push(frame));
  lane.client.on('stream:end', (frame) => seen.ends.push(frame));
  lane.client.on('stream:error', (frame) => seen.errors.push(frame));
  lane.client.on('stream:cancel', (frame) => seen.cancels.push(frame));
  return seen;
}

async function waitConnections(
  nodeId: keyof typeof TOKENS,
  count: number,
): Promise<void> {
  const reached = await until(async () => {
    const health = await brokerHealth(port);
    return health.nodes.find((node) => node.nodeId === nodeId)?.connections === count;
  });
  if (!reached) throw new Error(`node '${nodeId}' never reached ${count} connections`);
}

const makeInvocation = (id: string, arg: string): Invocation => ({
  id,
  ts: new Date().toISOString(),
  from: 'caller',
  to: 'target',
  argv: ['echo', arg],
  stdin: null,
  timeoutMs: 30_000,
});

const makeResult = (id: string, stdout: string): Result => ({
  id,
  ts: new Date().toISOString(),
  from: 'target',
  code: 0,
  stdout,
  stderr: '',
  failure: 'none',
  refusal: 'none',
  retryAfterMs: null,
  transportCause: null,
  detail: '',
  truncated: false,
});

const makeStreamOpen = (streamId: string, from: string, to: string): StreamOpen => ({
  streamId,
  ts: new Date().toISOString(),
  from,
  to,
  source: { kind: 'profile', profile: 'logs', args: [], stdin: null, cursor: null },
  timeoutMs: 30_000,
  requestedWindowBytes: 1_024,
});

const makeStreamChunk = (
  streamId: string,
  from: string,
  seq: number,
  text: string,
): StreamChunk =>
  StreamChunkSchema.parse({
    streamId,
    from,
    seq,
    channel: 'data',
    encoding: 'base64',
    data: Buffer.from(text).toString('base64'),
    bytes: Buffer.byteLength(text),
    cursor: null,
  });

const makeStreamEnd = (streamId: string, from: string, lastSeq: number): StreamEnd => ({
  streamId,
  from,
  lastSeq,
  code: 0,
  reason: 'completed',
  cursor: null,
});

const makeStreamError = (
  streamId: string,
  from: string,
  detail: string,
): StreamError => ({
  streamId,
  from,
  failure: 'rejected',
  refusal: 'none',
  retryAfterMs: null,
  transportCause: null,
  reason: 'error',
  detail,
});

const makeEventPublish = (bootId: string, seq: number, text: string): EventPublish => ({
  topic: TOPIC,
  producer: 'target',
  bootId,
  seq,
  observedAt: null,
  cursor: null,
  encoding: 'base64',
  data: Buffer.from(text).toString('base64'),
  bytes: Buffer.byteLength(text),
});

const decodeBase64 = (value: string | undefined): string =>
  value === undefined ? '' : Buffer.from(value, 'base64').toString();

beforeAll(async () => {
  port = freePort();
  broker = await startBroker(
    brokerConfig(TOKENS, {
      port,
      capabilities: {
        caller: [
          { operation: 'stream', targets: ['target'] },
          { operation: 'subscribe', targets: ['target'] },
        ],
        target: [
          { operation: 'stream', targets: ['target'] },
          { operation: 'publish', targets: ['target'] },
        ],
      },
      commandGrants: [{ caller: 'caller', targets: ['target'], command: 'echo' }],
      topics: {
        [TOPIC]: {
          producer: 'target',
          subscribers: ['caller'],
          delivery: 'ordered',
          queueDepth: 8,
          maxEventsPerSecond: 100,
        },
      },
    }),
  );
});

afterEach(async () => {
  while (openLanes.length > 0) openLanes.pop()?.close();
  expect(
    await until(async () => {
      const health = await brokerHealth(port);
      return (
        health.nodes.every((node) => node.connections === 0) &&
        health.streams.active === 0 &&
        health.events.subscriptions === 0
      );
    }),
  ).toBe(true);
});

afterAll(async () => {
  await broker?.stop();
});

describe('broker connection binding', () => {
  test('RPC answers are accepted only from the dispatched target socket, while each socket serves its own calls', async () => {
    const caller = await connectLane('caller', false);
    const targetA = await connectLane('target', true);
    await waitConnections('target', 1);

    const callerResults: Result[] = [];
    const invokesA: Invocation[] = [];
    const invokesB: Invocation[] = [];
    caller.client.on('rpc:result', (result) => callerResults.push(result));
    targetA.client.on('rpc:invoke', (invocation) => invokesA.push(invocation));

    const call1 = crypto.randomUUID();
    const call1Ack = await caller.client.request(
      'rpc:call',
      makeInvocation(call1, 'first'),
      TIMEOUT,
    );
    expect(call1Ack.accepted).toBe(true);
    expect(await until(() => invokesA.some((inv) => inv.id === call1))).toBe(true);

    // A second serving connection of the same node becomes newest for future dispatches.
    const targetB = await connectLane('target', true);
    targetB.client.on('rpc:invoke', (invocation) => invokesB.push(invocation));
    await waitConnections('target', 2);

    // targetB must not answer call1, which was dispatched to targetA.
    expect(
      await targetB.client.request(
        'rpc:result',
        makeResult(call1, 'forged-by-B'),
        TIMEOUT,
      ),
    ).toEqual({
      ok: false,
    });
    await settle();
    expect(callerResults).toHaveLength(0);

    // A new call goes to targetB (newest); targetA must not answer it.
    const call2 = crypto.randomUUID();
    const call2Ack = await caller.client.request(
      'rpc:call',
      makeInvocation(call2, 'second'),
      TIMEOUT,
    );
    expect(call2Ack.accepted).toBe(true);
    expect(await until(() => invokesB.some((inv) => inv.id === call2))).toBe(true);
    expect(invokesA.some((inv) => inv.id === call2)).toBe(false);
    expect(
      await targetA.client.request(
        'rpc:result',
        makeResult(call2, 'forged-by-A'),
        TIMEOUT,
      ),
    ).toEqual({
      ok: false,
    });
    await settle();
    expect(callerResults).toHaveLength(0);

    // Each assigned socket answers its own in-flight call cleanly.
    expect(
      await targetA.client.request(
        'rpc:result',
        makeResult(call1, 'answer-from-A'),
        TIMEOUT,
      ),
    ).toEqual({
      ok: true,
    });
    expect(
      await targetB.client.request(
        'rpc:result',
        makeResult(call2, 'answer-from-B'),
        TIMEOUT,
      ),
    ).toEqual({
      ok: true,
    });
    expect(await until(() => callerResults.length === 2)).toBe(true);
    await settle();
    expect(callerResults).toHaveLength(2);
    expect(callerResults.find((r) => r.id === call1)).toMatchObject({
      code: 0,
      failure: 'none',
      stdout: 'answer-from-A',
    });
    expect(callerResults.find((r) => r.id === call2)).toMatchObject({
      code: 0,
      failure: 'none',
      stdout: 'answer-from-B',
    });
  });

  test('stream frames from a sibling connection of the same caller or producer are refused without disrupting the active stream', async () => {
    const callerA = await connectLane('caller', false);
    const prodA = await connectLane('target', true);
    await waitConnections('target', 1);
    const seenCallerA = collectStreamEvents(callerA);
    const seenProdA = collectStreamEvents(prodA);

    const stream1 = crypto.randomUUID();
    const open1 = makeStreamOpen(stream1, 'caller', 'target');
    expect((await callerA.client.request('stream:open', open1, TIMEOUT)).accepted).toBe(
      true,
    );
    expect(
      await until(() => seenProdA.invokes.some((inv) => inv.open.streamId === stream1)),
    ).toBe(true);

    // Connect sibling sockets for both caller and producer.
    const callerB = await connectLane('caller', false);
    const prodB = await connectLane('target', true);
    await waitConnections('caller', 2);
    await waitConnections('target', 2);
    const seenCallerB = collectStreamEvents(callerB);
    const seenProdB = collectStreamEvents(prodB);

    // callerB cannot grant credit before callerA does.
    const window1 = { streamId: stream1, from: 'caller', creditBytes: 64 };
    expect((await callerB.client.request('stream:window', window1, TIMEOUT)).ok).toBe(
      false,
    );
    await settle();
    expect(seenProdA.windows).toHaveLength(0);

    // Grant credit from callerA so prodB's forged chunk tests socket binding rather than zero credit.
    expect((await callerA.client.request('stream:window', window1, TIMEOUT)).ok).toBe(
      true,
    );
    expect(await until(() => seenProdA.windows.length === 1)).toBe(true);

    // Every forged control or data frame from callerB or prodB is refused without failing stream1.
    const forgedAcks = [
      await callerB.client.request('stream:window', window1, TIMEOUT),
      await callerB.client.request(
        'stream:cancel',
        { streamId: stream1, from: 'caller', reason: 'forged-callerB' },
        TIMEOUT,
      ),
      await prodB.client.request(
        'stream:chunk',
        makeStreamChunk(stream1, 'target', 0, 'forged'),
        TIMEOUT,
      ),
      await prodB.client.request(
        'stream:end',
        makeStreamEnd(stream1, 'target', -1),
        TIMEOUT,
      ),
      await prodB.client.request(
        'stream:error',
        makeStreamError(stream1, 'target', 'forged-error'),
        TIMEOUT,
      ),
      await prodB.client.request(
        'stream:cancel',
        { streamId: stream1, from: 'target', reason: 'forged-prodB' },
        TIMEOUT,
      ),
    ];
    expect(forgedAcks.map((ack) => ack.ok)).toEqual([
      false,
      false,
      false,
      false,
      false,
      false,
    ]);
    await settle();
    expect(seenCallerA.chunks).toHaveLength(0);
    expect(seenCallerA.ends).toHaveLength(0);
    expect(seenCallerA.errors).toHaveLength(0);
    expect(seenProdA.cancels).toHaveLength(0);
    expect((await brokerHealth(port)).streams.active).toBe(1);

    // Meanwhile (callerB, prodB) opens and serves its own independent stream concurrently.
    const stream2 = crypto.randomUUID();
    const open2 = makeStreamOpen(stream2, 'caller', 'target');
    expect((await callerB.client.request('stream:open', open2, TIMEOUT)).accepted).toBe(
      true,
    );
    expect(
      await until(() => seenProdB.invokes.some((inv) => inv.open.streamId === stream2)),
    ).toBe(true);
    expect((await brokerHealth(port)).streams.active).toBe(2);

    // (callerA, prodA) completes stream1 cleanly while stream2 stays active.
    const chunk1 = makeStreamChunk(stream1, 'target', 0, 'alpha');
    expect((await prodA.client.request('stream:chunk', chunk1, TIMEOUT)).ok).toBe(true);
    expect(
      (
        await prodA.client.request(
          'stream:end',
          makeStreamEnd(stream1, 'target', 0),
          TIMEOUT,
        )
      ).ok,
    ).toBe(true);
    expect(
      await until(() => seenCallerA.chunks.length === 1 && seenCallerA.ends.length === 1),
    ).toBe(true);
    const chunkA = seenCallerA.chunks[0];
    expect(
      chunkA?.encoding === 'raw'
        ? Buffer.from(chunkA.data).toString()
        : decodeBase64(chunkA?.data),
    ).toBe('alpha');
    expect(seenCallerA.ends[0]?.reason).toBe('completed');
    expect((await brokerHealth(port)).streams.active).toBe(1);

    // (callerB, prodB) completes stream2 cleanly.
    const window2 = { streamId: stream2, from: 'caller', creditBytes: 64 };
    const chunk2 = makeStreamChunk(stream2, 'target', 0, 'beta');
    expect((await callerB.client.request('stream:window', window2, TIMEOUT)).ok).toBe(
      true,
    );
    expect(await until(() => seenProdB.windows.length === 1)).toBe(true);
    expect((await prodB.client.request('stream:chunk', chunk2, TIMEOUT)).ok).toBe(true);
    expect(
      (
        await prodB.client.request(
          'stream:end',
          makeStreamEnd(stream2, 'target', 0),
          TIMEOUT,
        )
      ).ok,
    ).toBe(true);
    expect(
      await until(() => seenCallerB.chunks.length === 1 && seenCallerB.ends.length === 1),
    ).toBe(true);
    const chunkB = seenCallerB.chunks[0];
    expect(
      chunkB?.encoding === 'raw'
        ? Buffer.from(chunkB.data).toString()
        : decodeBase64(chunkB?.data),
    ).toBe('beta');
    expect(seenCallerB.ends[0]?.reason).toBe('completed');
    expect((await brokerHealth(port)).streams.active).toBe(0);
  });

  test('self-stream across two sockets of the same node routes cancel to the peer socket and blocks cross-role frames', async () => {
    const selfCaller = await connectLane('target', false);
    const selfProducer = await connectLane('target', true);
    await waitConnections('target', 2);
    const seenCaller = collectStreamEvents(selfCaller);
    const seenProducer = collectStreamEvents(selfProducer);

    const openSelf = async (): Promise<string> => {
      const id = crypto.randomUUID();
      const ack = await selfCaller.client.request(
        'stream:open',
        makeStreamOpen(id, 'target', 'target'),
        TIMEOUT,
      );
      expect(ack.accepted).toBe(true);
      expect(
        await until(() => seenProducer.invokes.some((inv) => inv.open.streamId === id)),
      ).toBe(true);
      return id;
    };

    // Producer socket cancelling delivers stream:cancel to callerSocketId, not back to producerSocketId.
    const pCancelId = await openSelf();
    const pCancel = { streamId: pCancelId, from: 'target', reason: 'producer-stopped' };
    expect(
      (await selfProducer.client.request('stream:cancel', pCancel, TIMEOUT)).ok,
    ).toBe(true);
    expect(
      await until(
        () =>
          seenCaller.cancels.some((c) => c.streamId === pCancelId) &&
          seenCaller.ends.some((e) => e.streamId === pCancelId),
      ),
    ).toBe(true);
    await settle();
    expect(seenProducer.cancels.some((c) => c.streamId === pCancelId)).toBe(false);

    // Caller socket cancelling delivers stream:cancel to producerSocketId, not back to callerSocketId.
    const cCancelId = await openSelf();
    const cCancel = { streamId: cCancelId, from: 'target', reason: 'caller-stopped' };
    expect((await selfCaller.client.request('stream:cancel', cCancel, TIMEOUT)).ok).toBe(
      true,
    );
    expect(
      await until(
        () =>
          seenProducer.cancels.some((c) => c.streamId === cCancelId) &&
          seenCaller.ends.some((e) => e.streamId === cCancelId),
      ),
    ).toBe(true);
    await settle();
    expect(seenCaller.cancels.some((c) => c.streamId === cCancelId)).toBe(false);

    // Producer socket cannot grant credit; caller socket cannot send chunk, end, or error.
    const chunkId = await openSelf();
    const selfWindow = { streamId: chunkId, from: 'target', creditBytes: 64 };
    expect(
      (await selfProducer.client.request('stream:window', selfWindow, TIMEOUT)).ok,
    ).toBe(false);
    expect(
      (await selfCaller.client.request('stream:window', selfWindow, TIMEOUT)).ok,
    ).toBe(true);
    const badChunk = makeStreamChunk(chunkId, 'target', 0, 'bad');
    expect((await selfCaller.client.request('stream:chunk', badChunk, TIMEOUT)).ok).toBe(
      false,
    );
    expect(await until(async () => (await brokerHealth(port)).streams.active === 0)).toBe(
      true,
    );
    expect(seenCaller.chunks.some((c) => c.streamId === chunkId)).toBe(false);
    expect(
      seenCaller.errors.some((e) => e.streamId === chunkId && e.from === 'broker'),
    ).toBe(true);

    const endId = await openSelf();
    const badEnd = makeStreamEnd(endId, 'target', -1);
    expect((await selfCaller.client.request('stream:end', badEnd, TIMEOUT)).ok).toBe(
      false,
    );
    expect(await until(async () => (await brokerHealth(port)).streams.active === 0)).toBe(
      true,
    );

    const errorId = await openSelf();
    const badError = makeStreamError(errorId, 'target', 'bad');
    expect((await selfCaller.client.request('stream:error', badError, TIMEOUT)).ok).toBe(
      false,
    );
    expect(await until(async () => (await brokerHealth(port)).streams.active === 0)).toBe(
      true,
    );
  });

  test('event:unsubscribe is refused from a sibling connection of the same subscriber node and keeps delivery alive', async () => {
    const publisher = await connectLane('target', true);
    const subA = await connectLane('caller', false);
    const subB = await connectLane('caller', false);
    await waitConnections('caller', 2);

    const framesA: EventFrame[] = [];
    const framesB: EventFrame[] = [];
    const acceptDelivery =
      (bucket: EventFrame[]) =>
      (frame: EventFrame, ack: (r: EventDeliveryAck) => void) => {
        bucket.push(frame);
        ack({ accepted: true, refusal: 'none', detail: '' });
      };
    subA.client.on('event:event', acceptDelivery(framesA));
    subB.client.on('event:event', acceptDelivery(framesB));

    const subscriptionId = crypto.randomUUID();
    const subReq = { subscriptionId, topic: TOPIC, subscriber: 'caller', resume: null };
    expect((await subA.client.request('event:subscribe', subReq, TIMEOUT)).ok).toBe(true);
    expect((await brokerHealth(port)).events.subscriptions).toBe(1);

    // subB shares caller's nodeId but does not own this subscription socket.
    const wrongUnsub = {
      subscriptionId,
      topic: TOPIC,
      subscriber: 'caller',
      reason: 'wrong-socket',
    };
    const refused = await subB.client.request('event:unsubscribe', wrongUnsub, TIMEOUT);
    expect(refused).toMatchObject({ ok: false, failure: 'rejected' });
    expect((await brokerHealth(port)).events.subscriptions).toBe(1);

    // The subscription stays live and receives published events on subA only.
    const bootId = crypto.randomUUID();
    const first = makeEventPublish(bootId, 0, 'still-alive');
    expect((await publisher.client.request('event:publish', first, TIMEOUT)).ok).toBe(
      true,
    );
    expect(await until(() => framesA.length === 1)).toBe(true);
    await settle();
    expect(framesA[0]).toMatchObject({ subscriptionId, seq: 0 });
    expect(decodeBase64(framesA[0]?.data)).toBe('still-alive');
    expect(framesB).toHaveLength(0);

    // The owning socket unsubscribes cleanly.
    const ownerUnsub = {
      subscriptionId,
      topic: TOPIC,
      subscriber: 'caller',
      reason: 'done',
    };
    expect((await subA.client.request('event:unsubscribe', ownerUnsub, TIMEOUT)).ok).toBe(
      true,
    );
    expect((await brokerHealth(port)).events.subscriptions).toBe(0);

    // No further events arrive after the real unsubscribe.
    const second = makeEventPublish(bootId, 1, 'after-close');
    expect((await publisher.client.request('event:publish', second, TIMEOUT)).ok).toBe(
      true,
    );
    await settle();
    expect(framesA).toHaveLength(1);
  });
});
