import { afterAll, beforeAll, expect, test } from 'bun:test';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { bindUnixSocket } from 'stitchkit/files';
import {
  createServiceFetch,
  createWireClient,
  WireServiceError,
} from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import type {
  ServiceDescriptor,
  ServiceGrant,
} from '../packages/contracts/src/service/policy-schema.ts';
import type { WireFeed } from '../packages/local-client/src/feed.ts';
import type { StreamItem } from '../packages/local-client/src/readers.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { AgentHandle } from '../packages/runtime/src/node/agent-contract.ts';
import { brokerConfig, freePort, waitConnected } from './support.ts';

/**
 * Verifies delivery certainty when a streaming service owner exceeds its declared `responseBytes`:
 * the owner has already executed the request, so the consumer must receive `invalid-response` with
 * `delivery: 'unknown'` and `refusal: 'none'` (both on chunk 0 and after earlier chunks), while
 * genuine pre-dispatch refusals keep `delivery: 'not-dispatched'`.
 */

const STREAM_LIMITS = { requestBytes: 1024, responseBytes: 4, timeoutMs: 20_000 };
const streamOp = (id: string, effect: 'read' | 'write') => ({
  id,
  path: `/stream/${id}`,
  effect,
  limits: STREAM_LIMITS,
  response: { kind: 'stream' as const },
});
const descriptor: ServiceDescriptor = {
  service: 'example.stream-limit',
  revision: '1',
  maxInflight: 4,
  operations: [
    streamOp('exact', 'read'),
    streamOp('single-over', 'read'),
    streamOp('split-over', 'read'),
    streamOp('write-denied', 'write'),
  ],
};

const READER_TOKEN = 'a'.repeat(40);
const OUTSIDER_TOKEN = 'b'.repeat(40);
const WORKER_TOKEN = 'c'.repeat(40);

const encoder = new TextEncoder();
const decoder = new TextDecoder();

let root: string;
let ownerServer: ReturnType<typeof Bun.serve>;
let broker: Awaited<ReturnType<typeof startBroker>>;
let reader: AgentHandle;
let outsider: AgentHandle;
let worker: AgentHandle;
let readerWire: ReturnType<typeof createWireClient>;
let outsiderWire: ReturnType<typeof createWireClient>;
let readerFetch: ReturnType<typeof createServiceFetch>;
let outsiderFetch: ReturnType<typeof createServiceFetch>;

let ownerCalls = 0;
let releaseSecondChunk = Promise.withResolvers<void>();

beforeAll(async () => {
  root = await mkdtemp('/tmp/wire-stream-limit-');
  const ownerSocket = `${root}/owner.sock`;
  ownerServer = bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      fetch: createServiceIngress({
        descriptor,
        handler: (request) => {
          ownerCalls += 1;
          const { pathname } = new URL(request.url);
          if (pathname === '/stream/exact') {
            return new Response('abcd', {
              headers: { 'content-type': 'application/x-ndjson' },
            });
          }
          if (pathname === '/stream/single-over') {
            return new Response('abcde', {
              headers: { 'content-type': 'application/x-ndjson' },
            });
          }
          if (pathname === '/stream/split-over') {
            const gate = releaseSecondChunk.promise;
            return new Response(
              new ReadableStream<Uint8Array>({
                async start(controller) {
                  controller.enqueue(encoder.encode('abc'));
                  await gate;
                  try {
                    controller.enqueue(encoder.encode('de'));
                    controller.close();
                  } catch {
                    // The stream was already closed or cancelled before the second fragment landed.
                  }
                },
              }),
              { headers: { 'content-type': 'application/x-ndjson' } },
            );
          }
          return new Response('ok', {
            headers: { 'content-type': 'application/x-ndjson' },
          });
        },
      }),
    }),
  );

  const descriptorPath = `${root}/descriptor.json`;
  await writeFile(descriptorPath, JSON.stringify(descriptor));

  const readGrant: ServiceGrant = {
    caller: 'reader',
    target: 'worker',
    service: descriptor.service,
    scope: { kind: 'service-read' },
  };
  const port = freePort();
  broker = await startBroker(
    brokerConfig(
      { reader: READER_TOKEN, outsider: OUTSIDER_TOKEN, worker: WORKER_TOKEN },
      {
        port,
        serviceGrants: [readGrant],
        capabilities: {
          reader: [{ operation: 'stream', targets: ['worker'] }],
          outsider: [{ operation: 'stream', targets: ['worker'] }],
        },
      },
    ),
  );
  const url = `http://127.0.0.1:${port}`;
  reader = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'reader',
      brokers: [{ id: 'primary', url, token: READER_TOKEN }],
      agentSocket: `${root}/reader.sock`,
    }),
  );
  outsider = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'outsider',
      brokers: [{ id: 'primary', url, token: OUTSIDER_TOKEN }],
      agentSocket: `${root}/outsider.sock`,
    }),
  );
  worker = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      brokers: [{ id: 'primary', url, token: WORKER_TOKEN }],
      agentSocket: `${root}/worker.sock`,
      services: {
        grants: [readGrant],
        bindings: [
          {
            service: descriptor.service,
            descriptorPath,
            socketPath: ownerSocket,
            endpointPath: '/invoke',
            maxInflight: 4,
            limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 20_000 },
          },
        ],
      },
    }),
  );
  await waitConnected(reader, outsider, worker);

  readerWire = createWireClient({ socketPath: `${root}/reader.sock` });
  outsiderWire = createWireClient({ socketPath: `${root}/outsider.sock` });
  readerFetch = createServiceFetch(readerWire, {
    to: 'worker',
    baseUrl: 'http://owner.invalid',
    descriptor,
  });
  outsiderFetch = createServiceFetch(outsiderWire, {
    to: 'worker',
    baseUrl: 'http://owner.invalid',
    descriptor,
  });
});

afterAll(async () => {
  releaseSecondChunk.resolve();
  readerWire?.close();
  outsiderWire?.close();
  await reader?.stop();
  await outsider?.stop();
  await worker?.stop();
  await broker?.stop();
  ownerServer?.stop(true);
  if (root !== undefined) await rm(root, { recursive: true, force: true });
});

function scriptedFeed(items: readonly StreamItem[]): WireFeed<StreamItem> {
  let index = 0;
  const feed: WireFeed<StreamItem> = {
    [Symbol.asyncIterator]() {
      return this;
    },
    async next() {
      if (index >= items.length) return { done: true, value: undefined };
      const value = items[index];
      index += 1;
      if (value === undefined) return { done: true, value: undefined };
      return { done: false, value };
    },
    async return() {
      index = items.length;
      return { done: true, value: undefined };
    },
    close() {
      index = items.length;
    },
  };
  return feed;
}

function expectOversizeOutcome(failure: unknown): void {
  expect(failure).toBeInstanceOf(WireServiceError);
  if (!(failure instanceof WireServiceError))
    throw new Error('expected WireServiceError');
  expect(failure.outcome).toMatchObject({
    status: 'failure',
    code: 'invalid-response',
    delivery: 'unknown',
    retryAfterMs: null,
    transportCause: null,
    refusal: 'none',
  });
  expect(failure.outcome.code).not.toBe('invalid-request');
  expect(failure.delivery).not.toBe('not-dispatched');
}

test('service stream at the exact responseBytes limit succeeds and reads all bytes', async () => {
  ownerCalls = 0;
  const response = await readerFetch('http://owner.invalid/stream/exact', {
    method: 'POST',
    body: '{}',
  });
  expect(response.status).toBe(200);
  expect(await response.text()).toBe('abcd');
  expect(ownerCalls).toBe(1);
});

test('single-chunk response 1 byte over responseBytes reports invalid-response with unknown delivery', async () => {
  ownerCalls = 0;
  const response = await readerFetch('http://owner.invalid/stream/single-over', {
    method: 'POST',
    body: '{}',
  });
  expect(response.status).toBe(200);
  const failure = await response.text().then(
    () => undefined,
    (error: unknown) => error,
  );
  expect(ownerCalls).toBe(1);
  expectOversizeOutcome(failure);
});

test('multi-chunk response exceeding responseBytes after the first fragment reports invalid-response with unknown delivery', async () => {
  ownerCalls = 0;
  releaseSecondChunk = Promise.withResolvers<void>();
  const response = await readerFetch('http://owner.invalid/stream/split-over', {
    method: 'POST',
    body: '{}',
  });
  expect(response.status).toBe(200);
  const body = response.body;
  if (body === null) throw new Error('expected streaming response body');
  const bodyReader = body.getReader();
  let received = '';
  let failure: unknown;
  try {
    while (received.length < 3) {
      const next = await bodyReader.read();
      if (next.done)
        throw new Error('stream closed before delivering the first fragment');
      received += decoder.decode(next.value, { stream: true });
    }
    expect(received).toBe('abc');
    expect(ownerCalls).toBe(1);
    releaseSecondChunk.resolve();
    try {
      for (;;) {
        const next = await bodyReader.read();
        if (next.done) break;
        received += decoder.decode(next.value, { stream: true });
      }
    } catch (error) {
      failure = error;
    }
  } finally {
    releaseSecondChunk.resolve();
    bodyReader.releaseLock();
  }
  // The fifth byte is over the ceiling of 4: what fits arrives, wherever the owner's reads ended.
  expect(received).toBe('abcd');
  expect(ownerCalls).toBe(1);
  expectOversizeOutcome(failure);
});

test('pre-dispatch refusals keep delivery not-dispatched and never reach the owner', async () => {
  const cases: Array<{
    run: () => Promise<unknown>;
    expected: Partial<WireServiceError['outcome']>;
  }> = [
    // 1. Denied write operation (refused by target executor before contacting the owner).
    {
      run: async () => {
        const response = await readerFetch('http://owner.invalid/stream/write-denied', {
          method: 'POST',
          body: '{}',
        });
        return response.text();
      },
      expected: {
        status: 'failure',
        code: 'denied',
        delivery: 'not-dispatched',
        refusal: 'policy',
      },
    },
    // 2. Invalid JSON request body (refused by createServiceFetch before opening a stream).
    {
      run: () =>
        readerFetch('http://owner.invalid/stream/exact', {
          method: 'POST',
          body: 'not json',
        }),
      expected: {
        status: 'failure',
        code: 'invalid-request',
        delivery: 'not-dispatched',
        refusal: 'request',
      },
    },
    // 3. Ungranted caller (refused by broker before forwarding to the worker).
    {
      run: async () => {
        const response = await outsiderFetch('http://owner.invalid/stream/exact', {
          method: 'POST',
          body: '{}',
        });
        return response.text();
      },
      expected: {
        status: 'failure',
        code: 'denied',
        delivery: 'not-dispatched',
        refusal: 'policy',
      },
    },
  ];
  for (const { run, expected } of cases) {
    ownerCalls = 0;
    const error = await run().then(
      () => undefined,
      (caught: unknown) => caught,
    );
    expect(error).toBeInstanceOf(WireServiceError);
    expect(error).toMatchObject({ outcome: expected });
    expect(ownerCalls).toBe(0);
  }
});

test('service stream adapter distinguishes mid-flight limits and post-chunk errors from pre-dispatch capacity', async () => {
  const streamId = crypto.randomUUID();
  const errorItem = (
    fields: Pick<
      Extract<StreamItem, { kind: 'error' }>['frame'],
      'failure' | 'refusal' | 'retryAfterMs' | 'reason' | 'detail' | 'delivery'
    >,
  ): StreamItem => ({
    kind: 'error',
    frame: {
      v: LOCAL_API_VERSION,
      streamId,
      from: 'broker',
      transportCause: null,
      ...fields,
    },
  });
  const chunkItem = (text: string): StreamItem => ({
    kind: 'chunk',
    frame: {
      v: LOCAL_API_VERSION,
      streamId,
      from: 'worker',
      seq: 0,
      channel: 'data',
      encoding: 'base64',
      data: Buffer.from(text).toString('base64'),
      bytes: Buffer.byteLength(text),
      cursor: null,
    },
    data: encoder.encode(text),
  });
  const cases: Array<{ items: StreamItem[]; expected: WireServiceError['outcome'] }> = [
    // Broker mid-flight limit on chunk 0: owner already emitted the rejected chunk.
    {
      items: [
        errorItem({
          failure: 'rejected',
          refusal: 'request',
          retryAfterMs: null,
          reason: 'limit',
          detail: 'stream exceeds the total byte ceiling',
        }),
      ],
      expected: {
        status: 'failure',
        code: 'invalid-response',
        delivery: 'unknown',
        retryAfterMs: null,
        transportCause: null,
        refusal: 'none',
        detail: 'stream exceeds the total byte ceiling',
        streamEndReason: 'limit',
      },
    },
    // Mid-flight local consumer buffer overflow: owner already dispatched chunks.
    {
      items: [
        errorItem({
          failure: 'rejected',
          refusal: 'capacity',
          retryAfterMs: null,
          reason: 'limit',
          detail: 'local stream buffer ceiling exceeded',
        }),
      ],
      expected: {
        status: 'failure',
        code: 'capacity',
        delivery: 'unknown',
        retryAfterMs: null,
        transportCause: null,
        refusal: 'capacity',
        detail: 'local stream buffer ceiling exceeded',
      },
    },
    // Pre-dispatch capacity refusal still reports not-dispatched and preserves retryAfterMs.
    {
      items: [
        errorItem({
          failure: 'denied',
          refusal: 'capacity',
          retryAfterMs: 50,
          reason: 'limit',
          detail: 'busy',
          delivery: 'not-dispatched',
        }),
      ],
      expected: {
        status: 'failure',
        code: 'capacity',
        delivery: 'not-dispatched',
        retryAfterMs: 50,
        transportCause: null,
        refusal: 'capacity',
        detail: 'busy',
      },
    },
    // Any failure arriving after a chunk was delivered cannot claim not-dispatched.
    {
      items: [
        chunkItem('ab'),
        errorItem({
          failure: 'denied',
          refusal: 'capacity',
          retryAfterMs: null,
          reason: 'limit',
          detail: 'post-chunk capacity error',
        }),
      ],
      expected: {
        status: 'failure',
        code: 'capacity',
        delivery: 'unknown',
        retryAfterMs: null,
        transportCause: null,
        refusal: 'capacity',
        detail: 'post-chunk capacity error',
      },
    },
  ];
  for (const { items, expected } of cases) {
    const fetch = createServiceFetch(
      {
        invokeService: async () => {
          throw new Error('unary path must not run');
        },
        stream: () => scriptedFeed(items),
      },
      { to: 'worker', baseUrl: 'http://owner.invalid', descriptor },
    );
    const response = await fetch('http://owner.invalid/stream/exact', {
      method: 'POST',
      body: '{}',
    });
    const failure = await response.text().then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(failure).toBeInstanceOf(WireServiceError);
    if (!(failure instanceof WireServiceError))
      throw new Error('expected WireServiceError');
    expect(failure.outcome).toEqual(expected);
  }
});
