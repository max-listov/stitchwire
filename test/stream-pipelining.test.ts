import { describe, expect, spyOn, test } from 'bun:test';
import { StreamProfileSchema } from '../packages/contracts/src/node/profiles.ts';
import { MAX_STREAM_WINDOW_BYTES } from '../packages/contracts/src/protocol/bounds.ts';
import type {
  StreamAck,
  StreamChunk,
  StreamEnd,
  StreamError,
  StreamInvoke,
  StreamLimits,
  StreamOpen,
  StreamWindow,
} from '../packages/contracts/src/protocol/stream.ts';
import { StreamRouter, type StreamSink } from '../packages/runtime/src/broker/streams.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { StreamConsumer } from '../packages/runtime/src/node/stream-consumer.ts';
import { ProducerFailure } from '../packages/runtime/src/node/stream-failure.ts';
import {
  ProducerSession,
  type ProducerTransport,
} from '../packages/runtime/src/node/stream-producer-session.ts';
import { ProducerSourceReader } from '../packages/runtime/src/node/stream-producer-source.ts';
import type {
  ServiceDispatch,
  ServiceExecutor,
} from '../packages/runtime/src/service/executor.ts';
import { instanceOf } from './narrow.ts';
import { settle, until } from './support.ts';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function makeServiceInvoke(
  limits: StreamLimits,
  streamId = crypto.randomUUID(),
): StreamInvoke {
  return {
    open: {
      streamId,
      ts: new Date().toISOString(),
      from: 'caller',
      to: 'worker',
      source: {
        kind: 'service',
        service: 'example.pipe',
        revision: '1',
        operation: 'feed',
        payload: '{}',
      },
      timeoutMs: 30_000,
      requestedWindowBytes: limits.maxWindowBytes,
    },
    limits,
  };
}

function makeServiceExecutor(
  body: ReadableStream<Uint8Array>,
  responseBytes: number,
  onAbort?: () => void,
): Pick<ServiceExecutor, 'openStream'> {
  return {
    openStream: async (call, signal): Promise<ServiceDispatch> => {
      signal.addEventListener('abort', () => onAbort?.(), { once: true });
      return {
        accepted: true,
        response: new Response(body, { status: 200 }),
        resolved: {
          accepted: true,
          binding: {
            service: 'example.pipe',
            descriptorPath: '/unused/descriptor.json',
            socketPath: '/unused/owner.sock',
            endpointPath: '/invoke',
            maxInflight: 4,
            limits: { requestBytes: 1024, responseBytes, timeoutMs: 30_000 },
          },
          operation: {
            id: 'feed',
            path: '/feed',
            effect: 'read',
            limits: { requestBytes: 1024, responseBytes, timeoutMs: 30_000 },
            response: { kind: 'stream' },
          },
          effect: 'read',
          limits: {
            requestBytes: 1024,
            responseBytes,
            timeoutMs: 30_000,
            maxInflight: 4,
          },
          ingress: {
            v: 1,
            id: call.id,
            caller: call.from,
            service: call.service,
            revision: call.revision ?? '1',
            operation: call.operation,
            payload: call.payload,
          },
        },
        timedOut: () => false,
        lifetimeExpired: () => false,
        close: async () => {
          // tolerates: the stream may have failed already, which is what the test did to it
          await body.cancel().catch(() => {});
        },
      };
    },
  };
}

function createDeferredTransport() {
  const sent: StreamChunk[] = [];
  const pendingAcks: Array<ReturnType<typeof Promise.withResolvers<StreamAck>>> = [];
  const ends: StreamEnd[] = [];
  const errors: StreamError[] = [];
  let currentInFlight = 0;
  let maxInFlight = 0;
  const transport: ProducerTransport = {
    chunk: (chunk) => {
      sent.push(chunk);
      currentInFlight += 1;
      if (currentInFlight > maxInFlight) maxInFlight = currentInFlight;
      const deferred = Promise.withResolvers<StreamAck>();
      pendingAcks.push(deferred);
      return deferred.promise.finally(() => {
        currentInFlight -= 1;
      });
    },
    end: async (end) => {
      ends.push(end);
      return { ok: true, detail: '' };
    },
    error: async (error) => {
      errors.push(error);
      return { ok: true, detail: '' };
    },
  };
  return {
    transport,
    sent,
    pendingAcks,
    ends,
    errors,
    get maxInFlight() {
      return maxInFlight;
    },
  };
}

function filledBytes(size: number, fill: number): Uint8Array {
  const bytes = new Uint8Array(size);
  bytes.fill(fill);
  return bytes;
}

describe('stream pipelining and credit accounting', () => {
  test('ProducerSession pipelines chunks up to credit, preserves order, and drains ACKs before stream:end', async () => {
    const chunkSize = 1_024;
    const chunkCount = 6;
    const limits: StreamLimits = {
      maxChunkBytes: chunkSize,
      maxWindowBytes: chunkSize * 4,
      maxStreamBytes: chunkSize * 16,
      slowConsumerTimeoutMs: 10_000,
    };
    const expected = new Uint8Array(chunkSize * chunkCount);
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        for (let index = 0; index < chunkCount; index += 1) {
          const piece = filledBytes(chunkSize, index + 1);
          expected.set(piece, index * chunkSize);
          controller.enqueue(piece);
        }
        controller.close();
      },
    });

    const spy = createDeferredTransport();
    let released = false;
    let done = false;
    const session = new ProducerSession(
      makeServiceInvoke(limits),
      null,
      makeServiceExecutor(stream, chunkSize * 16),
      spy.transport,
      () => {
        released = true;
      },
      () => {
        done = true;
      },
    );

    const runPromise = session.run();
    session.addCredit(chunkSize * 4);

    // Positive control: all 4 credited chunks dispatch concurrently before any ACK resolves.
    expect(await until(() => spy.sent.length === 4)).toBe(true);
    await settle();
    expect(spy.maxInFlight).toBe(4);
    expect(spy.sent.map((chunk) => chunk.seq)).toEqual([0, 1, 2, 3]);
    expect(spy.ends).toHaveLength(0);

    // Grant credit for the remaining 2 chunks while earlier ACKs are still in flight.
    session.addCredit(chunkSize * 2);
    expect(await until(() => spy.sent.length === 6)).toBe(true);
    await settle();
    expect(spy.maxInFlight).toBe(6);
    expect(spy.sent.map((chunk) => chunk.seq)).toEqual([0, 1, 2, 3, 4, 5]);
    // Negative control: stream:end must wait until every in-flight chunk ACK settles.
    expect(spy.ends).toHaveLength(0);

    for (let index = 0; index < 5; index += 1) {
      spy.pendingAcks[index]?.resolve({ ok: true, detail: '' });
    }
    await settle();
    expect(spy.ends).toHaveLength(0);

    spy.pendingAcks[5]?.resolve({ ok: true, detail: '' });
    await runPromise;

    expect(spy.errors).toHaveLength(0);
    expect(spy.ends).toHaveLength(1);
    expect(spy.ends[0]).toMatchObject({ reason: 'completed', lastSeq: 5, code: 0 });
    expect(released).toBe(true);
    expect(done).toBe(true);

    const received = new Uint8Array(chunkSize * chunkCount);
    let offset = 0;
    for (const chunk of spy.sent) {
      const decoded =
        chunk.encoding === 'raw' ? chunk.data : Buffer.from(chunk.data, 'base64');
      received.set(decoded, offset);
      offset += decoded.byteLength;
    }
    expect(received).toEqual(expected);
  });

  test('profile ProducerSession also pipelines chunks and drains in-flight ACKs before stream:end', async () => {
    const chunkSize = 1_024;
    const limits: StreamLimits = {
      maxChunkBytes: chunkSize,
      maxWindowBytes: chunkSize * 4,
      maxStreamBytes: chunkSize * 16,
      slowConsumerTimeoutMs: 10_000,
    };
    const profile = StreamProfileSchema.parse({
      bin: process.execPath,
      argv: ['-e', `process.stdout.write("a".repeat(${chunkSize * 3}));`],
      format: { mode: 'raw' },
      maxBytes: chunkSize * 16,
    });
    const invoke: StreamInvoke = {
      open: {
        streamId: crypto.randomUUID(),
        ts: new Date().toISOString(),
        from: 'caller',
        to: 'worker',
        source: {
          kind: 'profile',
          profile: 'burst',
          args: [],
          stdin: null,
          cursor: null,
        },
        timeoutMs: 30_000,
        requestedWindowBytes: limits.maxWindowBytes,
      },
      limits,
    };

    const spy = createDeferredTransport();
    const session = new ProducerSession(
      invoke,
      profile,
      undefined,
      spy.transport,
      () => {},
      () => {},
    );

    const runPromise = session.run();
    session.addCredit(chunkSize * 4);

    expect(
      await until(
        () => spy.sent.reduce((sum, chunk) => sum + chunk.bytes, 0) === chunkSize * 3,
      ),
    ).toBe(true);
    expect(spy.maxInFlight).toBeGreaterThanOrEqual(3);
    await settle();
    expect(spy.ends).toHaveLength(0);

    for (const ack of spy.pendingAcks) ack.resolve({ ok: true, detail: '' });
    await runPromise;

    expect(spy.errors).toHaveLength(0);
    expect(spy.ends).toHaveLength(1);
    expect(spy.ends[0]).toMatchObject({
      reason: 'completed',
      lastSeq: spy.sent.length - 1,
      code: 0,
    });
  });

  test('rejected ACK mid-window halts production, cancels source, and emits stream:error without stream:end', async () => {
    const chunkSize = 1_024;
    const limits: StreamLimits = {
      maxChunkBytes: chunkSize,
      maxWindowBytes: chunkSize * 4,
      maxStreamBytes: chunkSize * 16,
      slowConsumerTimeoutMs: 10_000,
    };
    let produced = 0;
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (produced >= 8) {
          controller.close();
          return;
        }
        produced += 1;
        controller.enqueue(filledBytes(chunkSize, produced));
      },
    });

    const spy = createDeferredTransport();
    let aborted = false;
    const session = new ProducerSession(
      makeServiceInvoke(limits),
      null,
      makeServiceExecutor(stream, chunkSize * 16, () => {
        aborted = true;
      }),
      spy.transport,
      () => {},
      () => {},
    );

    const runPromise = session.run();
    session.addCredit(chunkSize * 4);
    expect(await until(() => spy.sent.length === 4)).toBe(true);

    // Reject chunk 1 mid-window while chunks 2 and 3 remain unsettled.
    spy.pendingAcks[0]?.resolve({ ok: true, detail: '' });
    spy.pendingAcks[1]?.resolve({ ok: false, detail: 'broker rejected seq 1' });
    await runPromise;

    expect(aborted).toBe(true);
    expect(spy.sent).toHaveLength(4);
    expect(spy.ends).toHaveLength(0);
    expect(spy.errors).toHaveLength(1);
    expect(spy.errors[0]?.reason).toBe('error');
    expect(spy.errors[0]?.detail).toContain('broker rejected seq 1');
  });

  test('transport promise rejection mid-window emits stream:error and suppresses stream:end', async () => {
    const chunkSize = 1_024;
    const limits: StreamLimits = {
      maxChunkBytes: chunkSize,
      maxWindowBytes: chunkSize * 4,
      maxStreamBytes: chunkSize * 16,
      slowConsumerTimeoutMs: 10_000,
    };
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(filledBytes(chunkSize, 1));
        controller.enqueue(filledBytes(chunkSize, 2));
        controller.close();
      },
    });

    const spy = createDeferredTransport();
    const session = new ProducerSession(
      makeServiceInvoke(limits),
      null,
      makeServiceExecutor(stream, chunkSize * 16),
      spy.transport,
      () => {},
      () => {},
    );

    const runPromise = session.run();
    session.addCredit(chunkSize * 4);
    expect(await until(() => spy.pendingAcks.length === 2)).toBe(true);

    spy.pendingAcks[0]?.reject(new Error('socket write failed'));
    await runPromise;

    expect(spy.ends).toHaveLength(0);
    expect(spy.errors).toHaveLength(1);
    expect(spy.errors[0]?.reason).toBe('error');
    expect(spy.errors[0]?.detail).toContain('socket write failed');
  });

  test('credit that comes after a rejected chunk does not replace the reason', async () => {
    const chunkSize = 1_024;
    const limits: StreamLimits = {
      maxChunkBytes: chunkSize,
      maxWindowBytes: chunkSize * 2,
      maxStreamBytes: chunkSize * 16,
      slowConsumerTimeoutMs: 10_000,
    };
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        controller.enqueue(filledBytes(chunkSize, 1));
      },
    });
    const spy = createDeferredTransport();
    let granted = false;
    const session: ProducerSession = new ProducerSession(
      makeServiceInvoke(limits),
      null,
      // The owner is stopped by the rejection, before the session has reported it.
      makeServiceExecutor(stream, chunkSize * 16, () => {
        granted = true;
        session.addCredit(chunkSize);
      }),
      spy.transport,
      () => {},
      () => {},
    );
    const run = session.run();
    session.addCredit(chunkSize * 2);
    expect(await until(() => spy.pendingAcks.length === 2)).toBe(true);
    await settle();
    spy.pendingAcks[0]?.resolve({ ok: false, detail: 'broker rejected seq 0' });
    await run;
    expect(granted).toBe(true);
    expect(spy.ends).toEqual([]);
    expect(spy.errors.map(({ reason }) => reason)).toEqual(['error']);
    expect(spy.errors[0]?.detail).toContain('broker rejected seq 0');
  });

  test('external timeout or limit cancellation is not overwritten by a subsequent rejected chunk ACK', async () => {
    const chunkSize = 1_024;
    const limits: StreamLimits = {
      maxChunkBytes: chunkSize,
      maxWindowBytes: chunkSize * 2,
      maxStreamBytes: chunkSize * 16,
      slowConsumerTimeoutMs: 10_000,
    };

    for (const stage of ['drain-in-flight', 'credit-wait'] as const) {
      for (const expectedReason of ['timeout', 'limit'] as const) {
        let produced = 0;
        const stream =
          stage === 'drain-in-flight'
            ? new ReadableStream<Uint8Array>({
                start(controller) {
                  controller.enqueue(filledBytes(chunkSize, 1));
                  controller.enqueue(filledBytes(chunkSize, 2));
                  controller.close();
                },
              })
            : new ReadableStream<Uint8Array>({
                pull(controller) {
                  if (produced >= 4) {
                    controller.close();
                    return;
                  }
                  produced += 1;
                  controller.enqueue(filledBytes(chunkSize, produced));
                },
              });

        const spy = createDeferredTransport();
        const session = new ProducerSession(
          makeServiceInvoke(limits),
          null,
          makeServiceExecutor(stream, chunkSize * 16),
          spy.transport,
          () => {},
          () => {},
        );

        const runPromise = session.run();
        session.addCredit(chunkSize * 2);
        expect(await until(() => spy.pendingAcks.length === 2)).toBe(true);
        // Let the reader settle into `drainInFlight()` (or `credit.wait()` for chunk 3) before cancelling.
        await settle();

        let pendingCancel: Promise<void> | undefined;
        if (expectedReason === 'timeout') {
          pendingCancel = session.cancel('timeout', true);
        } else {
          // Exceeding maxWindowBytes triggers a reported `limit` cancellation.
          session.addCredit(chunkSize * 10);
        }

        // Settle both in-flight ACKs with failures immediately after cancellation is recorded.
        spy.pendingAcks[0]?.resolve({
          ok: false,
          detail: 'late broker rejection after cancellation',
        });
        spy.pendingAcks[1]?.reject(
          new Error('late transport failure after cancellation'),
        );

        await Promise.all([runPromise, pendingCancel]);

        expect(spy.errors).toHaveLength(0);
        expect(spy.ends).toHaveLength(1);
        expect(spy.ends[0]?.reason).toBe(expectedReason);
      }
    }
  });

  test('ProducerSession.runService honors cancellation recorded while serviceSource.open() is in flight', async () => {
    const limits: StreamLimits = {
      maxChunkBytes: 1_024,
      maxWindowBytes: 4_096,
      maxStreamBytes: 16_384,
      slowConsumerTimeoutMs: 10_000,
    };

    for (const scenario of [
      { reason: 'cancelled' as const, report: false, expectedEnds: 0 },
      { reason: 'timeout' as const, report: true, expectedEnds: 1 },
    ]) {
      const openGate = Promise.withResolvers<void>();
      let bodyRead = false;
      let closed = false;
      const body = new ReadableStream<Uint8Array>(
        {
          pull() {
            bodyRead = true;
          },
        },
        { highWaterMark: 0 },
      );
      const getReaderSpy = spyOn(body, 'getReader');
      const executor: Pick<ServiceExecutor, 'openStream'> = {
        openStream: async (call) => {
          await openGate.promise;
          return {
            accepted: true,
            response: new Response(body, { status: 200 }),
            resolved: {
              accepted: true,
              binding: {
                service: 'example.pipe',
                descriptorPath: '/unused/descriptor.json',
                socketPath: '/unused/owner.sock',
                endpointPath: '/invoke',
                maxInflight: 4,
                limits: { requestBytes: 1024, responseBytes: 16_384, timeoutMs: 30_000 },
              },
              operation: {
                id: 'feed',
                path: '/feed',
                effect: 'read',
                limits: { requestBytes: 1024, responseBytes: 16_384, timeoutMs: 30_000 },
                response: { kind: 'stream' },
              },
              effect: 'read',
              limits: {
                requestBytes: 1024,
                responseBytes: 16_384,
                timeoutMs: 30_000,
                maxInflight: 4,
              },
              ingress: {
                v: 1,
                id: call.id,
                caller: call.from,
                service: call.service,
                revision: call.revision ?? '1',
                operation: call.operation,
                payload: call.payload,
              },
            },
            timedOut: () => false,
            lifetimeExpired: () => false,
            close: async () => {
              closed = true;
              // tolerates: the stream may have failed already, which is what the test did to it
              await body.cancel().catch(() => {});
            },
          };
        },
      };

      const spy = createDeferredTransport();
      const session = new ProducerSession(
        makeServiceInvoke(limits),
        null,
        executor,
        spy.transport,
        () => {},
        () => {},
      );
      const runPromise = session.run();
      session.addCredit(4_096);
      await settle();

      const cancelPromise = session.cancel(scenario.reason, scenario.report);
      openGate.resolve();
      await Promise.all([runPromise, cancelPromise]);

      expect(closed).toBe(true);
      expect(bodyRead).toBe(false);
      expect(getReaderSpy).not.toHaveBeenCalled();
      expect(spy.sent).toHaveLength(0);
      expect(spy.errors).toHaveLength(0);
      expect(spy.ends).toHaveLength(scenario.expectedEnds);
      if (scenario.expectedEnds === 1) expect(spy.ends[0]?.reason).toBe(scenario.reason);
    }
  });
});

describe('StreamConsumer window batching and 1 MiB ceiling', () => {
  test('protocol window ceiling is 1 MiB', () => {
    expect(MAX_STREAM_WINDOW_BYTES).toBe(1024 * 1024);
  });

  test('batches stream:window replenishments for 16 x 32 KiB chunks under 256 KiB window without slow-consumer', async () => {
    const chunkBytes = 32 * 1024;
    const windowBytes = 256 * 1024;
    const totalChunks = 16;
    const streamId = crypto.randomUUID();
    const routerEvents: Array<{ kind: string; payload: unknown }> = [];
    const sink: StreamSink = {
      invoke: (_socket, payload) => routerEvents.push({ kind: 'invoke', payload }),
      head: (_socket, payload) => routerEvents.push({ kind: 'head', payload }),
      chunk: (_socket, payload) => routerEvents.push({ kind: 'chunk', payload }),
      window: (_socket, payload) => routerEvents.push({ kind: 'window', payload }),
      cancel: (_socket, payload) => routerEvents.push({ kind: 'cancel', payload }),
      end: (_socket, payload) => routerEvents.push({ kind: 'end', payload }),
      error: (_socket, payload) => routerEvents.push({ kind: 'error', payload }),
    };
    const brokerCfg = BrokerConfigSchema.parse({
      nodes: [
        { id: 'caller', tokenSha256s: [sha256('a'.repeat(40))] },
        { id: 'producer', tokenSha256s: [sha256('b'.repeat(40))] },
      ],
      admission: {
        maxStreamChunkBytes: chunkBytes,
        maxStreamWindowBytes: windowBytes,
        streamSlowConsumerTimeoutMs: 1_000,
      },
    });
    const router = new StreamRouter(brokerCfg.admission, sink, 2);
    const openReq: StreamOpen = {
      streamId,
      ts: new Date().toISOString(),
      from: 'caller',
      to: 'producer',
      source: { kind: 'profile', profile: 'logs', args: [], stdin: null, cursor: null },
      timeoutMs: 30_000,
      requestedWindowBytes: windowBytes,
    };
    const decision = router.open(openReq, 'caller-sock', 'producer-sock');
    if (!decision.accepted) throw new Error('expected router open to succeed');

    const windows: StreamWindow[] = [];
    const consumer = new StreamConsumer(
      streamId,
      'caller',
      windowBytes,
      {
        window: async (window) => {
          windows.push(window);
          return router.window('caller-sock', 'caller', window);
        },
        cancel: async (cancel) => router.cancel('caller-sock', 'caller', cancel),
      },
      () => {},
    );

    await consumer.start(decision.limits);
    expect(windows).toHaveLength(1);
    expect(windows[0]?.creditBytes).toBe(windowBytes);

    const payload = Buffer.alloc(chunkBytes, 0x5a).toString('base64');
    for (let seq = 0; seq < totalChunks; seq += 1) {
      const chunk: StreamChunk = {
        streamId,
        from: 'producer',
        seq,
        channel: 'stdout',
        encoding: 'base64',
        data: payload,
        bytes: chunkBytes,
        cursor: null,
      };
      expect(router.chunk('producer-sock', 'producer', chunk)).toEqual({
        ok: true,
        detail: '',
      });
      consumer.pushChunk(chunk);
      const item = await consumer.next();
      expect(item.done).toBe(false);
    }

    const endFrame: StreamEnd = {
      streamId,
      from: 'producer',
      lastSeq: totalChunks - 1,
      code: 0,
      reason: 'completed',
      cursor: null,
    };
    expect(router.end('producer-sock', 'producer', endFrame)).toEqual({
      ok: true,
      detail: '',
    });
    consumer.pushEnd(endFrame);
    const finalItem = await consumer.next();
    expect(finalItem.done).toBe(false);
    expect('reason' in finalItem.value && finalItem.value.reason).toBe('completed');

    // Initial grant + batched replenishments (64 KiB each = 8 replenishments for 16 x 32 KiB chunks).
    const replenishments = windows.slice(1);
    expect(replenishments.length).toBeLessThanOrEqual(8);
    expect(replenishments.every((window) => window.creditBytes === 64 * 1024)).toBe(true);
    expect(routerEvents.filter((event) => event.kind === 'error')).toHaveLength(0);
    expect(router.status().active).toBe(0);
  });

  test('full-window burst exhausts router credit, arms slow-consumer timer, and batched replenishment restores credit', async () => {
    const chunkBytes = 32 * 1024;
    const windowBytes = 256 * 1024;
    const windowChunks = windowBytes / chunkBytes;
    const totalChunks = 16;
    const slowConsumerTimeoutMs = 1_000;
    const streamId = crypto.randomUUID();
    const routerEvents: Array<{ kind: string; payload: unknown }> = [];
    const sink: StreamSink = {
      invoke: (_socket, payload) => routerEvents.push({ kind: 'invoke', payload }),
      head: (_socket, payload) => routerEvents.push({ kind: 'head', payload }),
      chunk: (_socket, payload) => routerEvents.push({ kind: 'chunk', payload }),
      window: (_socket, payload) => routerEvents.push({ kind: 'window', payload }),
      cancel: (_socket, payload) => routerEvents.push({ kind: 'cancel', payload }),
      end: (_socket, payload) => routerEvents.push({ kind: 'end', payload }),
      error: (_socket, payload) => routerEvents.push({ kind: 'error', payload }),
    };
    const brokerCfg = BrokerConfigSchema.parse({
      nodes: [
        { id: 'caller', tokenSha256s: [sha256('a'.repeat(40))] },
        { id: 'producer', tokenSha256s: [sha256('b'.repeat(40))] },
      ],
      admission: {
        maxStreamChunkBytes: chunkBytes,
        maxStreamWindowBytes: windowBytes,
        streamSlowConsumerTimeoutMs: slowConsumerTimeoutMs,
      },
    });
    const router = new StreamRouter(brokerCfg.admission, sink, 2);
    const openReq: StreamOpen = {
      streamId,
      ts: new Date().toISOString(),
      from: 'caller',
      to: 'producer',
      source: { kind: 'profile', profile: 'logs', args: [], stdin: null, cursor: null },
      timeoutMs: 30_000,
      requestedWindowBytes: windowBytes,
    };
    const decision = router.open(openReq, 'caller-sock', 'producer-sock');
    if (!decision.accepted) throw new Error('expected router open to succeed');

    const windows: StreamWindow[] = [];
    const consumer = new StreamConsumer(
      streamId,
      'caller',
      windowBytes,
      {
        window: async (window) => {
          windows.push(window);
          return router.window('caller-sock', 'caller', window);
        },
        cancel: async (cancel) => router.cancel('caller-sock', 'caller', cancel),
      },
      () => {},
    );

    const payload = Buffer.alloc(chunkBytes, 0x3c).toString('base64');
    const makeChunk = (seq: number): StreamChunk => ({
      streamId,
      from: 'producer',
      seq,
      channel: 'stdout',
      encoding: 'base64',
      data: payload,
      bytes: chunkBytes,
      cursor: null,
    });

    await consumer.start(decision.limits);
    expect(windows).toHaveLength(1);

    // Push a complete 256 KiB window before draining anything so router credit drops to 0 and arms slowTimer.
    const timerSpy = spyOn(globalThis, 'setTimeout');
    try {
      for (let seq = 0; seq < windowChunks - 1; seq += 1) {
        const chunk = makeChunk(seq);
        expect(router.chunk('producer-sock', 'producer', chunk)).toEqual({
          ok: true,
          detail: '',
        });
        consumer.pushChunk(chunk);
      }
      expect(
        timerSpy.mock.calls.filter(([, delay]) => delay === slowConsumerTimeoutMs),
      ).toHaveLength(0);

      const finalWindowChunk = makeChunk(windowChunks - 1);
      expect(router.chunk('producer-sock', 'producer', finalWindowChunk)).toEqual({
        ok: true,
        detail: '',
      });
      consumer.pushChunk(finalWindowChunk);
      expect(
        timerSpy.mock.calls.filter(([, delay]) => delay === slowConsumerTimeoutMs),
      ).toHaveLength(1);
    } finally {
      timerSpy.mockRestore();
    }

    // Draining the first 32 KiB chunk stays below the 64 KiB batch threshold; draining the second emits 64 KiB.
    expect((await consumer.next()).done).toBe(false);
    expect(windows).toHaveLength(1);
    expect((await consumer.next()).done).toBe(false);
    expect(windows).toHaveLength(2);
    expect(windows[1]?.creditBytes).toBe(64 * 1024);

    // Restored 64 KiB credit lets the producer push two more chunks (driving credit back to 0).
    for (let seq = windowChunks; seq < windowChunks + 2; seq += 1) {
      const chunk = makeChunk(seq);
      expect(router.chunk('producer-sock', 'producer', chunk)).toEqual({
        ok: true,
        detail: '',
      });
      consumer.pushChunk(chunk);
    }

    // Drain the 8 buffered chunks (seq 2..9) to replenish full credit, then finish seq 10..15.
    for (let count = 0; count < windowChunks; count += 1) {
      expect((await consumer.next()).done).toBe(false);
    }
    for (let seq = windowChunks + 2; seq < totalChunks; seq += 1) {
      const chunk = makeChunk(seq);
      expect(router.chunk('producer-sock', 'producer', chunk)).toEqual({
        ok: true,
        detail: '',
      });
      consumer.pushChunk(chunk);
    }
    for (let seq = windowChunks + 2; seq < totalChunks; seq += 1) {
      expect((await consumer.next()).done).toBe(false);
    }

    const endFrame: StreamEnd = {
      streamId,
      from: 'producer',
      lastSeq: totalChunks - 1,
      code: 0,
      reason: 'completed',
      cursor: null,
    };
    expect(router.end('producer-sock', 'producer', endFrame)).toEqual({
      ok: true,
      detail: '',
    });
    consumer.pushEnd(endFrame);
    const finalItem = await consumer.next();
    expect(finalItem.done).toBe(false);
    expect('reason' in finalItem.value && finalItem.value.reason).toBe('completed');

    const replenishments = windows.slice(1);
    expect(replenishments).toHaveLength(8);
    expect(replenishments.every((window) => window.creditBytes === 64 * 1024)).toBe(true);
    expect(routerEvents.filter((event) => event.kind === 'error')).toHaveLength(0);
    expect(router.status().active).toBe(0);
  });

  test('bounds replenish threshold by windowBytes - maxChunkBytes when below floor(windowBytes / 4)', async () => {
    // 40 KiB window with 32 KiB maxChunkBytes: floor(40 KiB / 4) = 10 KiB, while window - chunk = 8 KiB.
    const windowBytes = 40 * 1024;
    const maxChunkBytes = 32 * 1024;
    const halfThresholdBytes = 4 * 1024;
    const windows: StreamWindow[] = [];
    const streamId = crypto.randomUUID();
    const consumer = new StreamConsumer(
      streamId,
      'caller',
      windowBytes,
      {
        window: async (window) => {
          windows.push(window);
          return { ok: true, detail: '' };
        },
        cancel: async () => ({ ok: true, detail: '' }),
      },
      () => {},
    );
    await consumer.start({
      maxChunkBytes,
      maxWindowBytes: windowBytes,
      maxStreamBytes: 256 * 1024,
      slowConsumerTimeoutMs: 5_000,
    });
    expect(windows.map((window) => window.creditBytes)).toEqual([windowBytes]);

    const chunkPayload = Buffer.alloc(halfThresholdBytes, 0x41).toString('base64');
    // 4 KiB consumed (< 8 KiB threshold): batched, no replenishment yet.
    consumer.pushChunk({
      streamId,
      from: 'producer',
      seq: 0,
      channel: 'data',
      encoding: 'base64',
      data: chunkPayload,
      bytes: halfThresholdBytes,
      cursor: null,
    });
    await consumer.next();
    expect(windows.map((window) => window.creditBytes)).toEqual([windowBytes]);

    // 8 KiB cumulative (=== windowBytes - maxChunkBytes, still < 10 KiB quarter window): replenishes now.
    consumer.pushChunk({
      streamId,
      from: 'producer',
      seq: 1,
      channel: 'data',
      encoding: 'base64',
      data: chunkPayload,
      bytes: halfThresholdBytes,
      cursor: null,
    });
    await consumer.next();
    expect(windows.map((window) => window.creditBytes)).toEqual([windowBytes, 8 * 1024]);
  });

  test('clamps replenish threshold to 1 for small windows at or below maxChunkBytes', async () => {
    const windows: StreamWindow[] = [];
    const streamId = crypto.randomUUID();
    const consumer = new StreamConsumer(
      streamId,
      'caller',
      1_024,
      {
        window: async (window) => {
          windows.push(window);
          return { ok: true, detail: '' };
        },
        cancel: async () => ({ ok: true, detail: '' }),
      },
      () => {},
    );
    await consumer.start({
      maxChunkBytes: 32 * 1024,
      maxWindowBytes: 1_024,
      maxStreamBytes: 64 * 1024,
      slowConsumerTimeoutMs: 5_000,
    });
    consumer.pushChunk({
      streamId,
      from: 'producer',
      seq: 0,
      channel: 'data',
      encoding: 'base64',
      data: Buffer.from('hi').toString('base64'),
      bytes: 2,
      cursor: null,
    });
    await consumer.next();
    expect(windows.map((window) => window.creditBytes)).toEqual([1_024, 2]);
  });
});

describe('ProducerSourceReader.readRaw microtask coalescing', () => {
  const defaultLimits: StreamLimits = {
    maxChunkBytes: 32 * 1024,
    maxWindowBytes: 256 * 1024,
    maxStreamBytes: 4 * 1024 * 1024,
    slowConsumerTimeoutMs: 10_000,
  };

  test('coalesces immediately available small chunks up to chunkLimit while preserving exact bytes', async () => {
    const pieceSize = 3_600;
    const expected = new Uint8Array(pieceSize * 20);
    for (let i = 0; i < expected.byteLength; i += 1) expected[i] = i & 0xff;

    let offset = 0;
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (offset >= expected.byteLength) {
          controller.close();
          return;
        }
        const nextEnd = Math.min(offset + pieceSize, expected.byteLength);
        controller.enqueue(expected.subarray(offset, nextEnd));
        offset = nextEnd;
      },
    });

    const frames: Uint8Array[] = [];
    const reader = new ProducerSourceReader(
      makeServiceInvoke(defaultLimits),
      async (_channel, bytes) => {
        frames.push(new Uint8Array(bytes));
      },
    );
    await reader.readRaw(stream, 'data');

    expect(frames.map((frame) => frame.byteLength)).toEqual([
      32 * 1024,
      32 * 1024,
      72_000 - 64 * 1024,
    ]);
    const combined = new Uint8Array(expected.byteLength);
    let writeOffset = 0;
    for (const frame of frames) {
      combined.set(frame, writeOffset);
      writeOffset += frame.byteLength;
    }
    expect(combined).toEqual(expected);
  });

  test('flushes an interactive chunk immediately before a gated second chunk arrives', async () => {
    const gate = Promise.withResolvers<void>();
    const stream = new ReadableStream<Uint8Array>({
      async start(controller) {
        controller.enqueue(encoder.encode('abc'));
        await gate.promise;
        controller.enqueue(encoder.encode('de'));
        controller.close();
      },
    });

    const frames: string[] = [];
    const reader = new ProducerSourceReader(
      makeServiceInvoke(defaultLimits),
      async (_channel, bytes) => {
        frames.push(decoder.decode(bytes));
      },
    );

    const readPromise = reader.readRaw(stream, 'data');
    // Negative control: first chunk must flush while the second chunk is still gated.
    expect(await until(() => frames.length === 1)).toBe(true);
    expect(frames).toEqual(['abc']);

    gate.resolve();
    await readPromise;
    expect(frames).toEqual(['abc', 'de']);
  });

  test('enforces idleTimeoutMs across the preserved pending read without dropping the first chunk', async () => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode('first'));
      },
    });

    const frames: string[] = [];
    const reader = new ProducerSourceReader(
      makeServiceInvoke(defaultLimits),
      async (_channel, bytes) => {
        frames.push(decoder.decode(bytes));
      },
    );

    // Small idle timeout verifies that the speculative pending read is still wrapped by the idle
    // ceiling on the next loop iteration; no wall-clock duration is asserted.
    const failure = await reader.readRaw(stream, 'data', 80).then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(frames).toEqual(['first']);
    expect(failure).toBeInstanceOf(ProducerFailure);
    expect(instanceOf(ProducerFailure, failure).reason).toBe('timeout');
    // tolerates: the stream may have failed already, which is what the test did to it
    await stream.cancel().catch(() => {});
  });

  test('flushes buffered bytes before surfacing an immediate upstream stream error', async () => {
    let pulled = 0;
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        pulled += 1;
        if (pulled === 1) {
          controller.enqueue(encoder.encode('partial'));
          return;
        }
        controller.error(new Error('upstream-stream-failed'));
      },
    });

    const frames: string[] = [];
    const reader = new ProducerSourceReader(
      makeServiceInvoke(defaultLimits),
      async (_channel, bytes) => {
        frames.push(decoder.decode(bytes));
      },
    );

    const failure = await reader.readRaw(stream, 'data').then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(frames).toEqual(['partial']);
    expect(failure).toBeInstanceOf(Error);
    expect(instanceOf(Error, failure).message).toBe('upstream-stream-failed');
  });
});
