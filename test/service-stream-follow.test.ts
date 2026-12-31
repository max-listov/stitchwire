import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import {
  classifyWireFailure,
  createServiceFetch,
  createWireClient,
  type FollowItem,
  type FollowServiceItem,
  followServiceStream,
  isPlannedStreamEnd,
  streamEndReasonOf,
  type WireFeed,
  WireServiceError,
} from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import { WIRE_PROTOCOL_CALLER_PROCESS_VERSION } from '../packages/contracts/src/protocol/protocol-version.ts';
import {
  type ServiceDescriptor,
  ServiceDescriptorSchema,
} from '../packages/contracts/src/service/policy-schema.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { streamSink } from '../packages/runtime/src/broker/sinks.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { NAMESPACE, startEventStand, TOPIC } from './event-stand.ts';
import { brokerLane, freePort, until } from './support.ts';

const WORKER_TOKEN = 'follow-stream-worker-token-0123456789abcdef';
const READER_TOKEN = 'follow-stream-reader-token-0123456789abcdef';
const decoder = new TextDecoder();
const encoder = new TextEncoder();

const SnapshotSchema = z.strictObject({
  generation: z.string(),
  seq: z.number().int().positive(),
  payload: z.string(),
});
type Snapshot = z.infer<typeof SnapshotSchema>;

/** Reads NDJSON lines from a streaming Response, yielding only complete newline-terminated records. */
async function* readNdjsonRecords<T>(
  response: Response,
  parse: (value: unknown) => T,
): AsyncGenerator<T> {
  const body = response.body;
  if (body === null) return;
  const reader = body.getReader();
  let buffer = '';
  try {
    for (;;) {
      const next = await reader.read();
      if (next.done) break;
      buffer += decoder.decode(next.value, { stream: true });
      for (;;) {
        const nl = buffer.indexOf('\n');
        if (nl === -1) break;
        const line = buffer.slice(0, nl).trim();
        buffer = buffer.slice(nl + 1);
        if (line.length > 0) yield parse(JSON.parse(line));
      }
    }
    const tail = `${buffer}${decoder.decode()}`.trim();
    if (tail.length > 0) yield parse(JSON.parse(tail));
  } finally {
    reader.releaseLock();
  }
}

interface FollowStand {
  readonly client: ReturnType<typeof createWireClient>;
  readonly readerFetch: ReturnType<typeof createServiceFetch>;
  readonly deniedFetch: ReturnType<typeof createServiceFetch>;
  readonly descriptor: ServiceDescriptor;
  readonly abortedAttempts: number[];
  readonly receivedCursors: number[];
  readonly setDropOnAttempt: (attempt: number | null) => void;
  readonly releaseSilent: () => void;
  readonly activeStreams: () => Promise<number>;
  readonly restart: (who: 'broker' | 'worker' | 'owner' | 'reader') => Promise<void>;
  readonly stop: () => Promise<void>;
}

async function startServiceFollowStand(): Promise<FollowStand> {
  const dir = mkdtempSync(join(tmpdir(), 'wire-follow-service-'));
  const port = freePort();
  const ownerSocket = join(dir, 'owner.sock');
  const descriptorPath = join(dir, 'descriptor.json');
  const deniedDescriptorPath = join(dir, 'denied-descriptor.json');

  const descriptor = ServiceDescriptorSchema.parse({
    service: 'example.feed',
    revision: '1',
    maxInflight: 8,
    operations: [
      {
        id: 'planned-rotate',
        path: '/feed/planned-rotate',
        effect: 'read',
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 2_000 },
        response: { kind: 'stream', lifetimeMs: 220 },
      },
      {
        id: 'opening-stall',
        path: '/feed/opening-stall',
        effect: 'read',
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 120 },
        response: { kind: 'stream', lifetimeMs: 5_000 },
      },
      {
        id: 'idle-stall',
        path: '/feed/idle-stall',
        effect: 'read',
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 2_000 },
        response: { kind: 'stream', lifetimeMs: 5_000, idleTimeoutMs: 140 },
      },
      {
        id: 'limit-small',
        path: '/feed/limit-small',
        effect: 'read',
        limits: { requestBytes: 4_096, responseBytes: 96, timeoutMs: 2_000 },
        response: { kind: 'stream', lifetimeMs: 5_000 },
      },
      {
        id: 'silent-watch',
        path: '/feed/silent-watch',
        effect: 'read',
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 2_000 },
        response: { kind: 'stream', lifetimeMs: 10_000 },
      },
      {
        id: 'watch-multi',
        path: '/feed/watch-multi',
        effect: 'read',
        limits: { requestBytes: 4_096, responseBytes: 160, timeoutMs: 2_000 },
        response: { kind: 'stream', lifetimeMs: 240 },
      },
    ],
  });
  const deniedDescriptor = ServiceDescriptorSchema.parse({
    service: 'example.secret',
    revision: '1',
    maxInflight: 4,
    operations: [
      {
        id: 'watch',
        path: '/secret/watch',
        effect: 'read',
        limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 2_000 },
        response: { kind: 'stream', lifetimeMs: 5_000 },
      },
    ],
  });
  writeFileSync(descriptorPath, JSON.stringify(descriptor));
  writeFileSync(deniedDescriptorPath, JSON.stringify(deniedDescriptor));

  const abortedAttempts: number[] = [];
  const receivedCursors: number[] = [];
  let attemptCounter = 0;
  let dropAttempt: number | null = null;
  let silentGate = Promise.withResolvers<void>();

  const ingress = createServiceIngress({
    descriptor,
    handler: async (request) => {
      const path = new URL(request.url).pathname;
      const body = z
        .object({
          cursor: z.number().int().min(0).default(0),
          mode: z.string().default('default'),
        })
        .parse(await request.json());

      if (path === '/feed/opening-stall') {
        // Never return headers until opening timeout aborts `request.signal`.
        await new Promise<void>((resolve) => {
          request.signal.addEventListener('abort', () => resolve(), { once: true });
        });
        return new Response(null, { status: 504 });
      }

      if (path === '/feed/idle-stall') {
        return new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(
                encoder.encode(
                  `${JSON.stringify({ generation: 'g1', seq: 1, payload: 'first' })}\n`,
                ),
              );
              // Stay open without writing so `idleTimeoutMs` fires before `lifetimeMs`.
              request.signal.addEventListener(
                'abort',
                () => {
                  try {
                    controller.close();
                  } catch {
                    // stream already errored/closed
                  }
                },
                { once: true },
              );
            },
          }),
          { status: 200, headers: { 'content-type': 'application/x-ndjson' } },
        );
      }

      if (path === '/feed/planned-rotate') {
        attemptCounter += 1;
        const attempt = attemptCounter;
        receivedCursors.push(body.cursor);
        request.signal.addEventListener('abort', () => abortedAttempts.push(attempt), {
          once: true,
        });
        return new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              if (body.mode === 'split-boundary' && body.cursor === 0) {
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({ generation: 'g1', seq: 1, payload: 'one' })}\n`,
                  ),
                );
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({ generation: 'g1', seq: 2, payload: 'two' })}\n`,
                  ),
                );
                // Half-written record 3 cut off by `lifetimeMs` (no trailing newline).
                controller.enqueue(encoder.encode('{"generation":"g1","seq":3,"pay'));
                // Hold open until `lifetimeMs` aborts the stream.
                return;
              }
              if (body.mode === 'split-boundary' && body.cursor >= 2) {
                for (let seq = body.cursor + 1; seq <= 4; seq += 1) {
                  controller.enqueue(
                    encoder.encode(
                      `${JSON.stringify({
                        generation: 'g1',
                        seq,
                        payload: seq === 3 ? 'complete-three' : 'final-four',
                      })}\n`,
                    ),
                  );
                }
                controller.close();
                return;
              }
              // Default single-record quiet stream held open until `lifetimeMs`.
              controller.enqueue(
                encoder.encode(
                  `${JSON.stringify({ generation: 'g1', seq: body.cursor + 1, payload: 'tick' })}\n`,
                ),
              );
            },
          }),
          { status: 200, headers: { 'content-type': 'application/x-ndjson' } },
        );
      }

      if (path === '/feed/limit-small') {
        receivedCursors.push(body.cursor);
        return new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              if (body.mode === 'oversized-first') {
                // Single record exceeds the 96-byte responseBytes ceiling: 0 complete items delivered.
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({
                      generation: 'g1',
                      seq: 1,
                      payload: 'x'.repeat(140),
                    })}\n`,
                  ),
                );
                controller.close();
                return;
              }
              if (body.mode === 'one-write' && body.cursor === 0) {
                // Both records reach the producer in one read that crosses the ceiling, as a busy
                // machine does to two separate writes: record 1 still fits below it.
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({ generation: 'g1', seq: 1, payload: 'ok1' })}\n${JSON.stringify(
                      {
                        generation: 'g1',
                        seq: 2,
                        payload: 'overflow-boundary-record-two',
                      },
                    )}\n`,
                  ),
                );
                // Left open: a body that ends at once names its length, and that is refused before
                // its first byte.
                return;
              }
              if (body.cursor === 0) {
                // Deliver record 1 first so it reaches the consumer before record 2 overflows 96 B.
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({ generation: 'g1', seq: 1, payload: 'ok1' })}\n`,
                  ),
                );
                setTimeout(() => {
                  try {
                    controller.enqueue(
                      encoder.encode(
                        `${JSON.stringify({
                          generation: 'g1',
                          seq: 2,
                          payload: 'overflow-boundary-record-two',
                        })}\n`,
                      ),
                    );
                    controller.close();
                  } catch {
                    // already closed/errored
                  }
                }, 20);
                return;
              }
              // Second attempt starts from cursor 1 and fits record 2 cleanly under 96 bytes.
              controller.enqueue(
                encoder.encode(
                  `${JSON.stringify({ generation: 'g1', seq: 2, payload: 'ok2' })}\n`,
                ),
              );
              controller.close();
            },
          }),
          { status: 200, headers: { 'content-type': 'application/x-ndjson' } },
        );
      }

      if (path === '/feed/silent-watch') {
        attemptCounter += 1;
        const attempt = attemptCounter;
        receivedCursors.push(body.cursor);
        request.signal.addEventListener('abort', () => abortedAttempts.push(attempt), {
          once: true,
        });
        return new Response(
          new ReadableStream<Uint8Array>({
            async start(controller) {
              if (body.mode === 'slow-consumer') {
                // Promptly emit two records so a slow consumer never trips publisher silence.
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({ generation: 'g1', seq: 1, payload: 'a' })}\n`,
                  ),
                );
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({ generation: 'g1', seq: 2, payload: 'b' })}\n`,
                  ),
                );
                controller.close();
                return;
              }
              if (body.cursor === 0) {
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({ generation: 'g1', seq: 1, payload: 'before-silence' })}\n`,
                  ),
                );
                // Stay silent on a live connection until caller's silence watchdog cancels us.
                await silentGate.promise;
                return;
              }
              controller.enqueue(
                encoder.encode(
                  `${JSON.stringify({ generation: 'g1', seq: 2, payload: 'after-silence' })}\n`,
                ),
              );
              controller.close();
            },
          }),
          { status: 200, headers: { 'content-type': 'application/x-ndjson' } },
        );
      }

      if (path === '/feed/watch-multi') {
        attemptCounter += 1;
        const attempt = attemptCounter;
        receivedCursors.push(body.cursor);
        return new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              if (dropAttempt === attempt) {
                // Abrupt owner drop mid-stream (transient failure).
                controller.error(new Error('transient owner drop'));
                return;
              }
              if (body.cursor === 0) {
                // Attempt 1: deliver seq 1, then hit planned `lifetimeMs` (240 ms).
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({ generation: 'g1', seq: 1, payload: 'p1' })}\n`,
                  ),
                );
                return;
              }
              if (body.cursor === 1) {
                // Attempt 2: deliver seq 2 first, then overflow 160-byte `responseBytes` on seq 3.
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({ generation: 'g1', seq: 2, payload: 'p2' })}\n`,
                  ),
                );
                setTimeout(() => {
                  try {
                    controller.enqueue(
                      encoder.encode(
                        `${JSON.stringify({
                          generation: 'g1',
                          seq: 3,
                          payload: 'x'.repeat(160),
                        })}\n`,
                      ),
                    );
                    controller.close();
                  } catch {
                    // already closed/errored
                  }
                }, 20);
                return;
              }
              if (body.cursor === 2) {
                // Attempt 4 (after transient drop on attempt 3): deliver seq 3, complete cleanly.
                controller.enqueue(
                  encoder.encode(
                    `${JSON.stringify({ generation: 'g1', seq: 3, payload: 'p3' })}\n`,
                  ),
                );
                controller.close();
                return;
              }
              // Clean completion reconnect attempt: deliver seq 4 and close.
              controller.enqueue(
                encoder.encode(
                  `${JSON.stringify({ generation: 'g1', seq: 4, payload: 'p4' })}\n`,
                ),
              );
              controller.close();
            },
          }),
          { status: 200, headers: { 'content-type': 'application/x-ndjson' } },
        );
      }

      return new Response(null, { status: 404 });
    },
  });

  const makeOwner = () =>
    bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
      Bun.serve({
        unix,
        idleTimeout: 30,
        fetch: ingress,
      }),
    );
  let owner = makeOwner();

  const makeBroker = () =>
    startBroker(
      BrokerConfigSchema.parse({
        host: '127.0.0.1',
        port,
        auditPath: join(dir, 'audit.jsonl'),
        nodes: [
          { id: 'worker', tokenSha256s: [sha256(WORKER_TOKEN)] },
          { id: 'reader', tokenSha256s: [sha256(READER_TOKEN)] },
        ],
        serviceGrants: [
          {
            caller: 'reader',
            target: 'worker',
            service: 'example.feed',
            scope: { kind: 'service-read' },
          },
        ],
      }),
    );
  let broker = await makeBroker();

  const makeWorkerAgent = () =>
    startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        serves: true,
        agentSocket: join(dir, 'worker.sock'),
        brokers: brokerLane(port, WORKER_TOKEN),
        services: {
          bindings: [
            {
              service: 'example.feed',
              descriptorPath,
              socketPath: ownerSocket,
              endpointPath: '/invoke',
              maxInflight: 8,
              limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 2_000 },
              streamLimits: { responseBytes: 65_536, lifetimeMs: 10_000 },
            },
            {
              service: 'example.secret',
              descriptorPath: deniedDescriptorPath,
              socketPath: join(dir, 'denied.sock'),
              endpointPath: '/invoke',
              maxInflight: 4,
              limits: { requestBytes: 4_096, responseBytes: 65_536, timeoutMs: 2_000 },
            },
          ],
          grants: [
            {
              caller: 'reader',
              target: 'worker',
              service: 'example.feed',
              scope: { kind: 'service-read' },
            },
          ],
        },
      }),
    );
  let workerAgent = await makeWorkerAgent();

  const makeReaderAgent = () =>
    startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        serves: false,
        agentSocket: join(dir, 'reader.sock'),
        brokers: brokerLane(port, READER_TOKEN),
      }),
    );
  let readerAgent = await makeReaderAgent();

  expect(await until(() => workerAgent.connected && readerAgent.connected, 10_000)).toBe(
    true,
  );

  const client = createWireClient({ socketPath: readerAgent.socketPath });
  const readerFetch = createServiceFetch(client, {
    to: 'worker',
    baseUrl: 'http://owner.invalid',
    descriptor,
  });
  const deniedFetch = createServiceFetch(client, {
    to: 'worker',
    baseUrl: 'http://owner.invalid',
    descriptor: deniedDescriptor,
  });

  return {
    client,
    readerFetch,
    deniedFetch,
    descriptor,
    abortedAttempts,
    receivedCursors,
    setDropOnAttempt(attempt) {
      dropAttempt = attempt;
    },
    releaseSilent() {
      silentGate.resolve();
      silentGate = Promise.withResolvers<void>();
    },
    activeStreams: async () => {
      const snapshot = await client.brokerHealth({ lane: 'primary' });
      return snapshot.status === 'read' ? snapshot.health.streams.active : -1;
    },
    async restart(who) {
      if (who === 'broker') {
        await broker.stop();
        broker = await makeBroker();
      } else if (who === 'worker') {
        await workerAgent.stop();
        workerAgent = await makeWorkerAgent();
      } else if (who === 'owner') {
        await owner.stop(true);
        owner = makeOwner();
      } else {
        await readerAgent.stop();
        readerAgent = await makeReaderAgent();
      }
    },
    async stop() {
      silentGate.resolve();
      client.close();
      await readerAgent.stop();
      await workerAgent.stop();
      await broker.stop();
      await owner.stop(true);
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

describe('service stream planned rotation, silence watchdog, and continuation', () => {
  test('distinguishes planned lifetimeMs end from opening timeout and idle stall without reading prose detail', async () => {
    const stand = await startServiceFollowStand();
    try {
      // 1. Planned lifetimeMs expiry emits structured `plannedEnd: true` + `streamEndReason: 'timeout'`
      //    while keeping the existing `detail` text untouched for consumers that still inspect it.
      let plannedError: unknown;
      const plannedRes = await stand.readerFetch(
        'http://owner.invalid/feed/planned-rotate',
        {
          method: 'POST',
          body: JSON.stringify({ cursor: 0 }),
        },
      );
      const records: Snapshot[] = [];
      try {
        for await (const rec of readNdjsonRecords(plannedRes, (v) =>
          SnapshotSchema.parse(v),
        )) {
          records.push(rec);
        }
      } catch (error) {
        plannedError = error;
      }
      expect(records.map((r) => r.seq)).toEqual([1]);
      expect(plannedError).toBeInstanceOf(WireServiceError);
      if (!(plannedError instanceof WireServiceError))
        throw new Error('expected WireServiceError');
      expect(plannedError.outcome.code).toBe('timeout');
      expect(plannedError.outcome.detail).toBe('service stream ended with timeout');
      expect(plannedError.streamEndReason).toBe('timeout');
      expect(plannedError.plannedEnd).toBe(true);
      expect(isPlannedStreamEnd(plannedError)).toBe(true);
      expect(isPlannedStreamEnd(new Error('wrapped', { cause: plannedError }))).toBe(
        true,
      );
      expect(streamEndReasonOf(plannedError)).toBe('timeout');
      expect(classifyWireFailure(plannedError)).toMatchObject({
        permanence: 'transient',
        delivery: 'unknown',
        retry: 'idempotent-only',
      });

      // Cross-copy structural check: a WireServiceError from another SDK copy (not instanceof).
      const foreignCopyError = Object.assign(new Error('Wire service timeout'), {
        name: 'WireServiceError',
        delivery: plannedError.delivery,
        refusal: plannedError.refusal,
        detail: plannedError.detail,
        transportCause: plannedError.transportCause,
        outcome: { ...plannedError.outcome },
      });
      expect(foreignCopyError instanceof WireServiceError).toBe(false);
      expect(isPlannedStreamEnd(foreignCopyError)).toBe(true);
      expect(streamEndReasonOf(foreignCopyError)).toBe('timeout');

      // 2. Real opening timeout (before HTTP headers) is NOT a planned end.
      let openingError: unknown;
      const openingRes = await stand.readerFetch(
        'http://owner.invalid/feed/opening-stall',
        {
          method: 'POST',
          body: JSON.stringify({ cursor: 0 }),
        },
      );
      try {
        for await (const _ of readNdjsonRecords(openingRes, (v) =>
          SnapshotSchema.parse(v),
        )) {
          // wait for timeout
        }
      } catch (error) {
        openingError = error;
      }
      expect(openingError).toBeInstanceOf(WireServiceError);
      if (!(openingError instanceof WireServiceError))
        throw new Error('expected WireServiceError');
      expect(openingError.outcome.code).toBe('timeout');
      expect(openingError.plannedEnd).toBe(false);
      expect(isPlannedStreamEnd(openingError)).toBe(false);

      // 3. Real idle stall (`idleTimeoutMs`) is NOT a planned end.
      let idleError: unknown;
      const idleRes = await stand.readerFetch('http://owner.invalid/feed/idle-stall', {
        method: 'POST',
        body: JSON.stringify({ cursor: 0 }),
      });
      try {
        for await (const _ of readNdjsonRecords(idleRes, (v) =>
          SnapshotSchema.parse(v),
        )) {
          // drain first chunk, then wait for idleTimeoutMs
        }
      } catch (error) {
        idleError = error;
      }
      expect(idleError).toBeInstanceOf(WireServiceError);
      if (!(idleError instanceof WireServiceError))
        throw new Error('expected WireServiceError');
      expect(idleError.outcome.code).toBe('timeout');
      expect(idleError.plannedEnd).toBe(false);
      expect(isPlannedStreamEnd(idleError)).toBe(false);
    } finally {
      await stand.stop();
    }
  });

  test('protocol-1 broker sink strips planned from stream:end, and followServiceStream treats protocol-1 timeout without planned as transient backoff', async () => {
    const emitted: Array<{ socketId: string; event: string; payload: unknown }> = [];
    const versions = new Map<string, number>([
      ['p1-sock', 1],
      ['p2-sock', WIRE_PROTOCOL_CALLER_PROCESS_VERSION],
    ]);
    const sink = streamSink(
      {
        to: (socketId) => ({
          emit: (event, ...args) => {
            emitted.push({ socketId, event, payload: args[0] });
            return true;
          },
        }),
      },
      { write: () => {} },
      { protocolVersionOf: (id) => versions.get(id) },
    );
    const frame = {
      streamId: crypto.randomUUID(),
      from: 'worker',
      lastSeq: 0,
      code: 0,
      reason: 'timeout' as const,
      cursor: null,
      planned: true as const,
    };
    sink.end('p1-sock', frame);
    sink.end('p2-sock', frame);
    expect(emitted[0]?.payload).not.toHaveProperty('planned');
    expect(emitted[1]?.payload).toHaveProperty('planned', true);

    // An old 0.70.0 agent omits `planned`: `isPlannedStreamEnd` stays false even with the legacy
    // English detail string, and `followServiceStream` falls back to transient backoff (`waiting`).
    const legacyTimeout = new WireServiceError({
      status: 'failure',
      code: 'timeout',
      delivery: 'unknown',
      retryAfterMs: null,
      transportCause: null,
      refusal: 'none',
      detail: 'service stream ended with timeout',
      streamEndReason: 'timeout',
    });
    expect(isPlannedStreamEnd(legacyTimeout)).toBe(false);

    let attempts = 0;
    const states: string[] = [];
    const values: number[] = [];
    const feed = followServiceStream<number>(
      async () => {
        attempts += 1;
        return (async function* () {
          if (attempts === 1) {
            yield 1;
            throw legacyTimeout;
          }
          yield 2;
        })();
      },
      { minPauseMs: 10, maxPauseMs: 20 },
    );
    for await (const item of feed) {
      if (item.kind === 'state') states.push(item.state);
      else values.push(item.value);
    }
    expect(values).toEqual([1, 2]);
    expect(states).toContain('waiting');
    expect(states).not.toContain('rotating');
  });

  test('continues across planned lifetimeMs end and responseBytes limit with split boundary record and slow consumer', async () => {
    const stand = await startServiceFollowStand();
    try {
      let cursor = 0;
      let attempt2SawUpdatedCursor = false;
      let openCount = 0;
      const states: Array<Extract<FollowServiceItem<Snapshot>, { kind: 'state' }>> = [];
      const seen: Snapshot[] = [];

      const feed = followServiceStream<Snapshot>(
        async (signal) => {
          openCount += 1;
          if (openCount === 2) attempt2SawUpdatedCursor = cursor === 2;
          const response = await stand.readerFetch(
            'http://owner.invalid/feed/planned-rotate',
            {
              method: 'POST',
              body: JSON.stringify({ cursor, mode: 'split-boundary' }),
              signal,
            },
          );
          return readNdjsonRecords(response, (v) => SnapshotSchema.parse(v));
        },
        { minPauseMs: 20, maxPauseMs: 100 },
      );

      for await (const item of feed) {
        if (item.kind === 'state') {
          states.push(item);
          continue;
        }
        // Slow consumer: pause asynchronously before advancing cursor so a premature next open
        // would observe the stale cursor and duplicate record 2.
        await new Promise((resolve) => setTimeout(resolve, 40));
        seen.push(item.value);
        cursor = item.value.seq;
      }

      expect(attempt2SawUpdatedCursor).toBe(true);
      expect(seen.map((s) => s.seq)).toEqual([1, 2, 3, 4]);
      expect(seen[2]?.payload).toBe('complete-three');
      expect(states.some((s) => s.state === 'rotating' && s.reason === 'timeout')).toBe(
        true,
      );
      expect(await until(async () => (await stand.activeStreams()) === 0, 5_000)).toBe(
        true,
      );

      // Byte ceiling (`limit`) after >= 1 complete item rotates cleanly from updated cursor, whether
      // the owner's records reach the producer in separate reads or in one that crosses the ceiling.
      for (const mode of ['default', 'one-write']) {
        let limitCursor = 0;
        const limitSeen: Snapshot[] = [];
        const limitStates: Array<
          Extract<FollowServiceItem<Snapshot>, { kind: 'state' }>
        > = [];
        const limitFeed = followServiceStream<Snapshot>(
          async (signal) => {
            const response = await stand.readerFetch(
              'http://owner.invalid/feed/limit-small',
              {
                method: 'POST',
                body: JSON.stringify({ cursor: limitCursor, mode }),
                signal,
              },
            );
            return readNdjsonRecords(response, (v) => SnapshotSchema.parse(v));
          },
          { minPauseMs: 10, maxPauseMs: 100 },
        );
        for await (const item of limitFeed) {
          if (item.kind === 'state') {
            limitStates.push(item);
            continue;
          }
          limitSeen.push(item.value);
          limitCursor = item.value.seq;
        }
        expect(limitSeen.map((s) => s.seq)).toEqual([1, 2]);
        // One read may end sooner than `minPauseMs`, and such an attempt waits instead of rotating.
        if (mode === 'default')
          expect(
            limitStates.some((s) => s.state === 'rotating' && s.reason === 'limit'),
          ).toBe(true);
      }

      // Negative control: `limit` before ANY complete item arrived stops instead of spinning forever.
      let zeroItemOpens = 0;
      let zeroItemError: unknown;
      const zeroItemFeed = followServiceStream<Snapshot>(
        async (signal) => {
          zeroItemOpens += 1;
          const response = await stand.readerFetch(
            'http://owner.invalid/feed/limit-small',
            {
              method: 'POST',
              body: JSON.stringify({ cursor: 0, mode: 'oversized-first' }),
              signal,
            },
          );
          return readNdjsonRecords(response, (v) => SnapshotSchema.parse(v));
        },
        { minPauseMs: 10, maxPauseMs: 50, onPermanentFailure: 'stop' },
      );
      try {
        for await (const _ of zeroItemFeed) {
          // should fail on attempt 1
        }
      } catch (error) {
        zeroItemError = error;
      }
      expect(zeroItemOpens).toBe(1);
      expect(zeroItemError).toBeInstanceOf(WireServiceError);
      expect(streamEndReasonOf(zeroItemError)).toBe('limit');
    } finally {
      await stand.stop();
    }
  });

  test('live silence watchdog reconnects quiet service streams and topic follows without firing during slow consumption', async () => {
    const stand = await startServiceFollowStand();
    try {
      // 1. Live service stream goes silent after record 1: watchdog cancels attempt 1 (propagating
      //    abort to owner) and reconnects from cursor 1 to receive record 2.
      let cursor = 0;
      const seen: number[] = [];
      const waitingProblems: Array<
        Extract<
          FollowServiceItem<Snapshot>,
          { kind: 'state'; state: 'waiting' }
        >['problem']
      > = [];
      const feed = followServiceStream<Snapshot>(
        async (signal) => {
          const response = await stand.readerFetch(
            'http://owner.invalid/feed/silent-watch',
            {
              method: 'POST',
              body: JSON.stringify({ cursor }),
              signal,
            },
          );
          return readNdjsonRecords(response, (v) => SnapshotSchema.parse(v));
        },
        { silenceTimeoutMs: 160, minPauseMs: 20, maxPauseMs: 50 },
      );
      for await (const item of feed) {
        if (item.kind === 'state' && item.state === 'waiting') {
          waitingProblems.push(item.problem);
          continue;
        }
        if (item.kind === 'item') {
          seen.push(item.value.seq);
          cursor = item.value.seq;
        }
      }
      expect(seen).toEqual([1, 2]);
      expect(waitingProblems.some((p) => p.silence === true)).toBe(true);
      expect(await until(() => stand.abortedAttempts.length >= 1, 5_000)).toBe(true);
      expect(await until(async () => (await stand.activeStreams()) === 0, 5_000)).toBe(
        true,
      );

      // 2. Slow consumer taking longer than `silenceTimeoutMs` does NOT trigger publisher silence.
      const slowSeen: number[] = [];
      let slowWaits = 0;
      const slowFeed = followServiceStream<Snapshot>(
        async (signal) => {
          const response = await stand.readerFetch(
            'http://owner.invalid/feed/silent-watch',
            {
              method: 'POST',
              body: JSON.stringify({ cursor: 0, mode: 'slow-consumer' }),
              signal,
            },
          );
          return readNdjsonRecords(response, (v) => SnapshotSchema.parse(v));
        },
        { silenceTimeoutMs: 100, minPauseMs: 20, maxPauseMs: 50 },
      );
      for await (const item of slowFeed) {
        if (item.kind === 'state' && item.state === 'waiting') slowWaits += 1;
        if (item.kind === 'item') {
          await new Promise((resolve) => setTimeout(resolve, 180));
          slowSeen.push(item.value.seq);
        }
      }
      expect(slowSeen).toEqual([1, 2]);
      expect(slowWaits).toBe(0);
    } finally {
      await stand.stop();
    }

    // 3. Topic `client.follow` silence watchdog through a real broker.
    const eventStand = await startEventStand(['reader']);
    const root = mkdtempSync(join(tmpdir(), 'wire-follow-silence-'));
    const reader = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        brokers: brokerLane(eventStand.port, eventStand.token('reader')),
        agentSocket: join(root, 'agent.sock'),
        events: { namespaces: { subscribe: [NAMESPACE] } },
      }),
    );
    using wire = createWireClient({ socketPath: reader.socketPath });
    const bootId = crypto.randomUUID();
    const topicFeed = wire.follow(
      { topic: TOPIC },
      { producer: 'producer', silenceTimeoutMs: 160, minPauseMs: 20, maxPauseMs: 60 },
    );
    const readTo = async (
      feed: WireFeed<FollowItem>,
      match: (item: FollowItem) => boolean,
    ): Promise<FollowItem> => {
      for (;;) {
        const next = await feed.next();
        if (next.done) throw new Error('topic feed ended unexpectedly');
        if (match(next.value)) return next.value;
      }
    };
    try {
      expect(await eventStand.declared('')).toBe(true);
      await readTo(topicFeed, (i) => i.kind === 'state' && i.state === 'ready');
      expect(await eventStand.publish(bootId, 1)).toMatchObject({ ok: true });
      const first = await readTo(topicFeed, (i) => i.kind === 'event');
      expect(first.kind === 'event' && first.frame.seq).toBe(1);

      // Publisher stops sending while the broker and both agents stay up: silence triggers waiting.
      const waited = await readTo(
        topicFeed,
        (i) => i.kind === 'state' && i.state === 'waiting',
      );
      expect(waited).toMatchObject({
        kind: 'state',
        state: 'waiting',
        problem: { silence: true },
      });
      await readTo(topicFeed, (i) => i.kind === 'state' && i.state === 'ready');
      expect(await eventStand.publish(bootId, 2)).toMatchObject({ ok: true });
      const second = await readTo(topicFeed, (i) => i.kind === 'event');
      expect(second.kind === 'event' && second.frame.seq).toBe(2);
    } finally {
      await topicFeed.return();
      await reader.stop();
      await eventStand.stop();
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('onPermanentFailure stop vs wait on permission refusal for both followServiceStream and client.follow', async () => {
    const stand = await startServiceFollowStand();
    try {
      // 1. followServiceStream with `onPermanentFailure: 'stop'` (default) fails on first denied.
      let stopAttempts = 0;
      let stopError: unknown;
      const stopFeed = followServiceStream<Snapshot>(
        async (signal) => {
          stopAttempts += 1;
          const res = await stand.deniedFetch('http://owner.invalid/secret/watch', {
            method: 'POST',
            body: JSON.stringify({}),
            signal,
          });
          return readNdjsonRecords(res, (v) => SnapshotSchema.parse(v));
        },
        { minPauseMs: 10, maxPauseMs: 40, onPermanentFailure: 'stop' },
      );
      try {
        for await (const _ of stopFeed) {
          // should reject immediately
        }
      } catch (error) {
        stopError = error;
      }
      expect(stopAttempts).toBe(1);
      expect(stopError).toBeInstanceOf(WireServiceError);
      expect(classifyWireFailure(stopError)).toMatchObject({
        permanence: 'permanent',
        retry: 'do-not-retry',
      });

      // 2. followServiceStream with `onPermanentFailure: 'wait'` retries with growing pauses.
      const pauses: number[] = [];
      const waitFeed = followServiceStream<Snapshot>(
        async (signal) => {
          const res = await stand.deniedFetch('http://owner.invalid/secret/watch', {
            method: 'POST',
            body: JSON.stringify({}),
            signal,
          });
          return readNdjsonRecords(res, (v) => SnapshotSchema.parse(v));
        },
        { minPauseMs: 20, maxPauseMs: 160, onPermanentFailure: 'wait' },
      );
      for await (const item of waitFeed) {
        if (item.kind === 'state' && item.state === 'waiting') {
          pauses.push(item.retryInMs);
          if (pauses.length >= 3) {
            waitFeed.close();
            break;
          }
        }
      }
      const [firstPause, , thirdPause] = pauses;
      expect(pauses.length).toBe(3);
      if (firstPause === undefined || thirdPause === undefined)
        throw new Error('expected 3 pauses');
      expect(thirdPause).toBeGreaterThanOrEqual(firstPause);
    } finally {
      await stand.stop();
    }

    // 3. Topic `client.follow` with `onPermanentFailure: 'stop'` stops on unauthorized topic.
    const eventStand = await startEventStand(['reader']);
    const root = mkdtempSync(join(tmpdir(), 'wire-follow-perm-'));
    const reader = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        brokers: brokerLane(eventStand.port, eventStand.token('reader')),
        agentSocket: join(root, 'agent.sock'),
        // Subscribe namespace deliberately omits `NAMESPACE` so the broker refuses `TOPIC`.
        events: { namespaces: { subscribe: ['other.'] } },
      }),
    );
    using wire = createWireClient({ socketPath: reader.socketPath });
    try {
      const deniedTopicFeed = wire.follow(
        { topic: TOPIC },
        { minPauseMs: 10, maxPauseMs: 40, onPermanentFailure: 'stop' },
      );
      let topicDeniedError: unknown;
      try {
        for await (const _ of deniedTopicFeed) {
          // should reject immediately on denied
        }
      } catch (error) {
        topicDeniedError = error;
      }
      expect(topicDeniedError).toBeDefined();
      expect(classifyWireFailure(topicDeniedError)).toMatchObject({
        permanence: 'permanent',
        retry: 'do-not-retry',
      });
    } finally {
      await reader.stop();
      await eventStand.stop();
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('non-StitchWire errors stop without onError and obey caller onError decisions (e.g. LAGGED)', async () => {
    class LaggedError extends Error {
      readonly code = 'LAGGED';
    }

    // Without `onError`: stops immediately and rethrows the foreign error.
    let noHandlerAttempts = 0;
    let thrown: unknown;
    const noHandler = followServiceStream<number>(async () => {
      noHandlerAttempts += 1;
      return (async function* () {
        yield 1;
        throw new LaggedError('cursor lagged behind journal');
      })();
    });
    try {
      for await (const _ of noHandler) {
        // should rethrow LaggedError
      }
    } catch (error) {
      thrown = error;
    }
    expect(noHandlerAttempts).toBe(1);
    expect(thrown).toBeInstanceOf(LaggedError);

    // With `onError`: caller resets cursor on `LAGGED` and asks the loop to retry.
    let cursor = 10;
    let retries = 0;
    const received: number[] = [];
    const withHandler = followServiceStream<number>(
      async () => {
        const startCursor = cursor;
        return (async function* () {
          if (startCursor === 10) throw new LaggedError('cursor lagged');
          yield 100;
        })();
      },
      {
        minPauseMs: 10,
        maxPauseMs: 20,
        onError(error) {
          if (error instanceof LaggedError) {
            retries += 1;
            cursor = 0;
            return { action: 'retry', delayMs: 5 };
          }
          return 'stop';
        },
      },
    );
    for await (const item of withHandler) {
      if (item.kind === 'item') received.push(item.value);
    }
    expect(retries).toBe(1);
    expect(received).toEqual([100]);
  });

  test('typed remote watch loop rewritten on followServiceStream survives planned end, byte limit, transient drop, and clean completion without string matching', async () => {
    const stand = await startServiceFollowStand();
    try {
      // Attempt 1 -> seq 1 + planned lifetimeMs rotation
      // Attempt 2 -> seq 2 + 160-byte responseBytes limit rotation
      // Attempt 3 -> abrupt owner drop (transient failure -> backoff)
      // Attempt 4 -> seq 3 + clean EOF -> onComplete: 'reconnect'
      // Attempt 5 -> seq 4
      stand.setDropOnAttempt(3);

      let cursor = 0;
      const events: string[] = [];
      const snapshots: Snapshot[] = [];
      const stop = new AbortController();

      const watch = followServiceStream<Snapshot>(
        async (signal) => {
          const response = await stand.readerFetch(
            'http://owner.invalid/feed/watch-multi',
            {
              method: 'POST',
              body: JSON.stringify({ cursor }),
              signal,
            },
          );
          return readNdjsonRecords(response, (v) => SnapshotSchema.parse(v));
        },
        {
          minPauseMs: 15,
          maxPauseMs: 50,
          onComplete: 'reconnect',
          onPermanentFailure: 'stop',
          signal: stop.signal,
        },
      );

      try {
        for await (const item of watch) {
          if (item.kind === 'state') {
            events.push(
              item.state === 'rotating' ? `rotating:${item.reason}` : item.state,
            );
            continue;
          }
          snapshots.push(item.value);
          cursor = item.value.seq;
          if (cursor >= 4) stop.abort();
        }
      } catch (error) {
        // Expected cancellation when `stop.abort()` fires after receiving seq 4.
        expect(classifyWireFailure(error)?.permanence).toBe('cancelled');
      }

      expect(snapshots.map((s) => s.seq)).toEqual([1, 2, 3, 4]);
      expect(events).toContain('rotating:timeout');
      expect(events).toContain('rotating:limit');
      expect(events).toContain('waiting');
      expect(stand.receivedCursors).toEqual([0, 1, 2, 2, 3]);
    } finally {
      await stand.stop();
    }
  });

  test('survives sequential restarts of broker, worker agent, owner service, and reader agent without losing or duplicating records', async () => {
    const stand = await startServiceFollowStand();
    const stop = new AbortController();
    let cursor = 0;
    const got: number[] = [];
    let unexpectedError: unknown;
    const loop = (async () => {
      try {
        for await (const item of followServiceStream<Snapshot>(
          async (signal) => {
            const response = await stand.readerFetch(
              'http://owner.invalid/feed/planned-rotate',
              {
                method: 'POST',
                body: JSON.stringify({ cursor }),
                signal,
              },
            );
            return readNdjsonRecords(response, (v) => SnapshotSchema.parse(v));
          },
          {
            signal: stop.signal,
            minPauseMs: 50,
            maxPauseMs: 400,
            silenceTimeoutMs: 3_000,
          },
        )) {
          if (item.kind === 'item') {
            cursor = item.value.seq;
            got.push(cursor);
          }
        }
      } catch (error) {
        if (!stop.signal.aborted) unexpectedError = error;
      }
    })();

    try {
      expect(await until(() => got.length >= 2, 5_000)).toBe(true);
      for (const who of ['broker', 'worker', 'owner', 'reader'] as const) {
        const before = got.length;
        await stand.restart(who);
        expect(
          await until(
            () => got.length >= before + 2 || unexpectedError !== undefined,
            10_000,
          ),
        ).toBe(true);
        expect(unexpectedError).toBeUndefined();
      }
      expect(got.every((v, idx) => v === idx + 1)).toBe(true);
    } finally {
      stop.abort();
      await loop;
      await stand.stop();
    }
  });

  test('missing local door socket classifies as transient unavailable across call, invokeService, stream, and subscribe (never permanent invalid-response)', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'wire-door-missing-'));
    const wire = createWireClient({ socketPath: join(dir, 'missing.sock') });
    const capture = async (run: () => Promise<unknown>): Promise<unknown> => {
      try {
        await run();
        return undefined;
      } catch (error) {
        return error;
      }
    };
    try {
      const results = await Promise.all([
        capture(() => wire.call({ to: 'worker', argv: ['echo'] })),
        capture(() =>
          wire.invokeService({
            to: 'worker',
            service: 'example.feed',
            operation: 'planned-rotate',
            payload: '{}',
            timeoutMs: 1_000,
          }),
        ),
        capture(async () => {
          for await (const _ of wire.stream({ to: 'worker', profile: 'logs' })) {
            // expects unavailable
          }
        }),
        capture(async () => {
          for await (const _ of wire.subscribe({ topic: 'example.events' })) {
            // expects unavailable
          }
        }),
      ]);
      for (const error of results) {
        expect(classifyWireFailure(error)).toMatchObject({
          source: 'client',
          code: 'unavailable',
          delivery: 'not-dispatched',
          permanence: 'transient',
          retry: 'safe',
        });
      }
    } finally {
      wire.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('backs off short-lived limit/planned/rotate attempts and enforces silenceTimeoutMs + abort on hung open() and unresponsive next()', async () => {
    const makeLimit = () =>
      new WireServiceError({
        status: 'failure',
        code: 'invalid-response',
        delivery: 'unknown',
        retryAfterMs: null,
        refusal: 'none',
        transportCause: null,
        detail: 'service stream ended with limit',
        streamEndReason: 'limit',
      });
    const makePlanned = () =>
      new WireServiceError({
        status: 'failure',
        code: 'timeout',
        delivery: 'unknown',
        retryAfterMs: null,
        refusal: 'none',
        transportCause: null,
        detail: 'service stream ended with timeout',
        streamEndReason: 'timeout',
        plannedEnd: true,
      });

    // 1. Sub-minPauseMs limit, planned end, and onError 'rotate' all back off instead of spinning.
    for (const kind of ['limit', 'planned', 'rotate'] as const) {
      let opens = 0;
      const states: string[] = [];
      const ac = new AbortController();
      const feed = followServiceStream<number>(
        async () => {
          opens += 1;
          return (async function* () {
            yield 1;
            if (kind === 'limit') throw makeLimit();
            if (kind === 'planned') throw makePlanned();
            throw new Error('custom-rotate');
          })();
        },
        {
          minPauseMs: 80,
          maxPauseMs: 200,
          signal: ac.signal,
          onError: kind === 'rotate' ? () => 'rotate' : undefined,
        },
      );
      try {
        for await (const item of feed) {
          if (item.kind === 'state') {
            states.push(item.state);
            if (item.state === 'waiting' && opens >= 2) ac.abort();
          }
        }
      } catch (error) {
        expect(classifyWireFailure(error)?.permanence).toBe('cancelled');
      }
      expect(opens).toBe(2);
      expect(states).toContain('waiting');
      expect(states).not.toContain('rotating');
    }

    // 2. Hung open() that ignores signal is recovered by silenceTimeoutMs and stops on outer abort.
    let hungOpens = 0;
    const hungOpenSilence: boolean[] = [];
    const hungOpenAc = new AbortController();
    try {
      for await (const item of followServiceStream<number>(
        () => {
          hungOpens += 1;
          return new Promise<AsyncIterable<number>>(() => {});
        },
        {
          silenceTimeoutMs: 60,
          minPauseMs: 10,
          maxPauseMs: 20,
          signal: hungOpenAc.signal,
        },
      )) {
        if (item.kind === 'state' && item.state === 'waiting') {
          hungOpenSilence.push(item.problem.silence === true);
          if (hungOpenSilence.length >= 2) hungOpenAc.abort();
        }
      }
    } catch (error) {
      expect(classifyWireFailure(error)?.permanence).toBe('cancelled');
    }
    expect(hungOpens).toBe(2);
    expect(hungOpenSilence).toEqual([true, true]);

    // 3. Source whose next() ignores AbortSignal is recovered by silenceTimeoutMs and stops on abort.
    let hungNextOpens = 0;
    const hungNextSilence: boolean[] = [];
    const hungNextAc = new AbortController();
    try {
      for await (const item of followServiceStream<number>(
        () => {
          hungNextOpens += 1;
          return {
            [Symbol.asyncIterator]: () => ({
              next: () => new Promise<IteratorResult<number>>(() => {}),
              return: () => new Promise<IteratorResult<number>>(() => {}),
            }),
          };
        },
        {
          silenceTimeoutMs: 60,
          minPauseMs: 10,
          maxPauseMs: 20,
          signal: hungNextAc.signal,
        },
      )) {
        if (item.kind === 'state' && item.state === 'waiting') {
          hungNextSilence.push(item.problem.silence === true);
          if (hungNextSilence.length >= 2) hungNextAc.abort();
        }
      }
    } catch (error) {
      expect(classifyWireFailure(error)?.permanence).toBe('cancelled');
    }
    expect(hungNextOpens).toBe(2);
    expect(hungNextSilence).toEqual([true, true]);
  });
});
