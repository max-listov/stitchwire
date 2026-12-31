import { expect, test } from 'bun:test';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import {
  createServiceFetch,
  createWireClient,
  WireServiceError,
} from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import { MAX_STREAM_TIMEOUT_MS } from '../packages/contracts/src/protocol/bounds.ts';
import {
  ServiceDescriptorSchema,
  type ServiceGrant,
  ServicePolicySchema,
} from '../packages/contracts/src/service/policy-schema.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { brokerConfig, freePort, until, waitConnected } from './support.ts';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const WatchInputSchema = z.strictObject({
  cursor: z.number().int().min(0).optional(),
  mode: z.enum(['hold', 'owner-window', 'executor-window']).optional(),
});

const descriptor = ServiceDescriptorSchema.parse({
  service: 'example.watch',
  revision: '1',
  maxInflight: 2,
  operations: [
    {
      id: 'events.watch',
      path: '/watch/events',
      effect: 'read',
      limits: { requestBytes: 4096, responseBytes: 4 * 1024 * 1024, timeoutMs: 5_000 },
      response: { kind: 'stream', lifetimeMs: MAX_STREAM_TIMEOUT_MS },
    },
    {
      id: 'events.window',
      path: '/watch/window',
      effect: 'read',
      limits: { requestBytes: 4096, responseBytes: 4 * 1024 * 1024, timeoutMs: 5_000 },
      // Short stream lifetime ceiling for deterministic cursor-resume boundary verification.
      response: { kind: 'stream', lifetimeMs: 250 },
    },
    {
      id: 'state.read',
      path: '/watch/state',
      effect: 'read',
      limits: { requestBytes: 4096, responseBytes: 65_536, timeoutMs: 5_000 },
      response: { kind: 'unary' },
    },
    {
      id: 'state.hold',
      path: '/watch/hold',
      effect: 'read',
      limits: { requestBytes: 4096, responseBytes: 65_536, timeoutMs: 5_000 },
      response: { kind: 'unary' },
    },
  ],
});

interface WatchFixture {
  root: string;
  readerFetch: ReturnType<typeof createServiceFetch>;
  loopbackFetch: ReturnType<typeof createServiceFetch>;
  activeStreams(): number;
  abortedSignals(): number;
  releaseHeldUnary(): void;
  heldUnaryCount(): number;
  stop(): Promise<void>;
}

async function startWatchFixture(options?: {
  maxStreamProducers?: number;
  maxInflight?: number;
}): Promise<WatchFixture> {
  const root = await mkdtemp(join(tmpdir(), 'wire-watch-budgets-'));
  const ownerSocket = join(root, 'owner.sock');
  const descriptorPath = join(root, 'descriptor.json');
  const maxInflight = options?.maxInflight ?? 2;
  const maxStreamProducers = options?.maxStreamProducers ?? 4;
  const activeDescriptor = ServiceDescriptorSchema.parse({
    ...descriptor,
    maxInflight,
  });
  await writeFile(descriptorPath, JSON.stringify(activeDescriptor));

  let activeStreams = 0;
  let abortedSignals = 0;
  const heldUnaryResolvers: Array<() => void> = [];

  const owner = bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      fetch: createServiceIngress({
        descriptor: activeDescriptor,
        handler: async (request) => {
          const { pathname } = new URL(request.url);
          if (pathname === '/watch/state') {
            return Response.json({ ok: true, activeStreams });
          }
          if (pathname === '/watch/hold') {
            await new Promise<void>((resolve) => {
              heldUnaryResolvers.push(resolve);
              request.signal.addEventListener('abort', () => resolve(), { once: true });
            });
            return Response.json({ held: true });
          }
          if (pathname === '/watch/events' || pathname === '/watch/window') {
            const input = WatchInputSchema.parse(
              JSON.parse((await request.text()) || '{}'),
            );
            const startCursor = input.cursor ?? 0;
            const mode = input.mode ?? 'hold';
            activeStreams += 1;
            let cleaned = false;
            const cleanup = () => {
              if (cleaned) return;
              cleaned = true;
              activeStreams -= 1;
            };
            request.signal.addEventListener(
              'abort',
              () => {
                abortedSignals += 1;
                cleanup();
              },
              { once: true },
            );
            return new Response(
              new ReadableStream<Uint8Array>({
                start(controller) {
                  if (mode === 'owner-window') {
                    for (let seq = startCursor + 1; seq <= startCursor + 3; seq += 1) {
                      controller.enqueue(
                        encoder.encode(`${JSON.stringify({ seq, cursor: seq })}\n`),
                      );
                    }
                    cleanup();
                    controller.close();
                    return;
                  }
                  if (mode === 'executor-window') {
                    for (let seq = startCursor + 1; seq <= startCursor + 3; seq += 1) {
                      controller.enqueue(
                        encoder.encode(`${JSON.stringify({ seq, cursor: seq })}\n`),
                      );
                    }
                    // Stay open until executor lifetimeMs or caller disconnect aborts request.signal.
                    request.signal.addEventListener(
                      'abort',
                      () => {
                        try {
                          controller.close();
                        } catch {
                          /* stream already closed */
                        }
                      },
                      { once: true },
                    );
                    return;
                  }
                  controller.enqueue(
                    encoder.encode(
                      `${JSON.stringify({ seq: startCursor + 1, ready: true })}\n`,
                    ),
                  );
                  request.signal.addEventListener(
                    'abort',
                    () => {
                      try {
                        controller.close();
                      } catch {
                        /* stream already closed */
                      }
                    },
                    { once: true },
                  );
                },
                cancel() {
                  cleanup();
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

  const grants: ServiceGrant[] = [
    {
      caller: 'reader',
      target: 'worker',
      service: activeDescriptor.service,
      scope: { kind: 'service-read' },
    },
    {
      caller: 'worker',
      target: 'worker',
      service: activeDescriptor.service,
      scope: { kind: 'service-read' },
    },
  ];
  const policy = ServicePolicySchema.parse({
    bindings: [
      {
        service: activeDescriptor.service,
        descriptorPath,
        socketPath: ownerSocket,
        endpointPath: '/invoke',
        maxInflight,
        limits: { requestBytes: 4096, responseBytes: 65_536, timeoutMs: 5_000 },
        streamLimits: {
          responseBytes: 4 * 1024 * 1024,
          lifetimeMs: MAX_STREAM_TIMEOUT_MS,
        },
      },
    ],
    grants,
  });

  const token = 'watch-budget-token'.padEnd(40, 'x');
  const port = freePort();
  const broker = await startBroker(
    brokerConfig(
      { reader: token, worker: token },
      {
        port,
        serviceGrants: grants,
        capabilities: { reader: [{ operation: 'stream', targets: ['worker'] }] },
      },
    ),
  );
  const brokers = [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }];
  const workerSocket = join(root, 'worker.sock');
  const readerSocket = join(root, 'reader.sock');
  const worker = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      serves: true,
      brokers,
      agentSocket: workerSocket,
      admission: { maxStreamProducers, maxStreamConsumers: 8 },
      services: policy,
    }),
  );
  const reader = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'reader',
      serves: false,
      brokers,
      agentSocket: readerSocket,
      admission: { maxStreamProducers, maxStreamConsumers: 8 },
    }),
  );
  await waitConnected(reader, worker);
  const readerClient = createWireClient({ socketPath: readerSocket });
  const workerClient = createWireClient({ socketPath: workerSocket });
  const readerFetch = createServiceFetch(readerClient, {
    to: 'worker',
    baseUrl: 'http://owner.invalid',
    descriptor: activeDescriptor,
  });
  const loopbackFetch = createServiceFetch(workerClient, {
    to: 'worker',
    baseUrl: 'http://owner.invalid',
    descriptor: activeDescriptor,
  });

  return {
    root,
    readerFetch,
    loopbackFetch,
    activeStreams: () => activeStreams,
    abortedSignals: () => abortedSignals,
    heldUnaryCount: () => heldUnaryResolvers.length,
    releaseHeldUnary: () => {
      while (heldUnaryResolvers.length > 0) heldUnaryResolvers.pop()?.();
    },
    stop: async () => {
      while (heldUnaryResolvers.length > 0) heldUnaryResolvers.pop()?.();
      readerClient.close();
      workerClient.close();
      await reader.stop();
      await worker.stop();
      await broker.stop();
      owner.stop(true);
      await rm(root, { recursive: true, force: true });
    },
  };
}

async function readFirstLine(response: Response) {
  const reader = response.body?.getReader();
  if (reader === undefined) throw new Error('expected streaming response body');
  const first = await reader.read();
  expect(first.done).toBe(false);
  return { reader, line: decoder.decode(first.value) };
}

test('long-lived service streams do not starve unary RPCs on the same service socket (brokered and loopback)', async () => {
  const fixture = await startWatchFixture({ maxInflight: 2, maxStreamProducers: 4 });
  const abortA = new AbortController();
  const abortB = new AbortController();
  const abortThird = new AbortController();
  try {
    // Fill every stream slot on the service socket (`maxInflight: 2`) with 15-minute streams.
    const streamA = await fixture.readerFetch('http://owner.invalid/watch/events', {
      method: 'POST',
      body: JSON.stringify({ mode: 'hold' }),
      signal: abortA.signal,
    });
    const { reader: readerA, line: lineA } = await readFirstLine(streamA);
    expect(lineA).toContain('"ready":true');

    const streamB = await fixture.loopbackFetch('http://owner.invalid/watch/events', {
      method: 'POST',
      body: JSON.stringify({ mode: 'hold' }),
      signal: abortB.signal,
    });
    const { reader: readerB, line: lineB } = await readFirstLine(streamB);
    expect(lineB).toContain('"ready":true');
    expect(fixture.activeStreams()).toBe(2);

    // Negative control: a 3rd concurrent stream still hits stream capacity.
    const streamThird = await fixture.readerFetch('http://owner.invalid/watch/events', {
      method: 'POST',
      body: JSON.stringify({ mode: 'hold' }),
      signal: abortThird.signal,
    });
    const thirdError = await streamThird.text().then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(thirdError).toBeInstanceOf(WireServiceError);
    expect(thirdError).toMatchObject({ outcome: { code: 'capacity' } });

    // Positive control: unary RPCs on the exact same service socket MUST succeed without starvation!
    const remoteUnary = await fixture.readerFetch('http://owner.invalid/watch/state', {
      method: 'POST',
      body: '{}',
    });
    expect(remoteUnary.status).toBe(200);
    expect(await remoteUnary.json()).toEqual({ ok: true, activeStreams: 2 });

    const localUnary = await fixture.loopbackFetch('http://owner.invalid/watch/state', {
      method: 'POST',
      body: '{}',
    });
    expect(localUnary.status).toBe(200);
    expect(await localUnary.json()).toEqual({ ok: true, activeStreams: 2 });

    await readerA.cancel();
    await readerB.cancel();
    expect(await until(() => fixture.activeStreams() === 0, 5_000)).toBe(true);

    // Reverse isolation: filling unary `maxInflight: 2` must NOT block opening a service stream.
    const unary1 = fixture.readerFetch('http://owner.invalid/watch/hold', {
      method: 'POST',
      body: '{}',
    });
    const unary2 = fixture.loopbackFetch('http://owner.invalid/watch/hold', {
      method: 'POST',
      body: '{}',
    });
    expect(await until(() => fixture.heldUnaryCount() === 2, 5_000)).toBe(true);

    const streamWhileUnaryFull = await fixture.readerFetch(
      'http://owner.invalid/watch/events',
      {
        method: 'POST',
        body: JSON.stringify({ mode: 'hold' }),
      },
    );
    const { reader: readerC, line: lineC } = await readFirstLine(streamWhileUnaryFull);
    expect(lineC).toContain('"ready":true');
    await readerC.cancel();
    fixture.releaseHeldUnary();
    expect((await unary1).status).toBe(200);
    expect((await unary2).status).toBe(200);
  } finally {
    abortA.abort();
    abortB.abort();
    abortThird.abort();
    await fixture.stop();
  }
}, 20_000);

test('client abort and body cancel immediately propagate request.signal to owner handler and release stream slots', async () => {
  const fixture = await startWatchFixture({ maxInflight: 2, maxStreamProducers: 1 });
  try {
    // 1. Brokered stream: caller AbortController aborts owner request.signal and frees the single producer slot.
    const beforeAbort = fixture.abortedSignals();
    const remoteAbort = new AbortController();
    const remoteRes = await fixture.readerFetch('http://owner.invalid/watch/events', {
      method: 'POST',
      body: JSON.stringify({ mode: 'hold' }),
      signal: remoteAbort.signal,
    });
    const { reader: remoteReader } = await readFirstLine(remoteRes);
    expect(fixture.activeStreams()).toBe(1);
    remoteAbort.abort();
    await remoteReader.read().catch(() => undefined);
    expect(await until(() => fixture.abortedSignals() > beforeAbort, 5_000)).toBe(true);
    expect(await until(() => fixture.activeStreams() === 0, 5_000)).toBe(true);

    // 2. Self-loopback stream: reader.cancel() immediately aborts owner request.signal and frees the single producer slot.
    const beforeCancel = fixture.abortedSignals();
    const localRes = await fixture.loopbackFetch('http://owner.invalid/watch/events', {
      method: 'POST',
      body: JSON.stringify({ mode: 'hold' }),
    });
    const { reader: localReader } = await readFirstLine(localRes);
    expect(fixture.activeStreams()).toBe(1);
    await localReader.cancel();
    expect(await until(() => fixture.abortedSignals() > beforeCancel, 5_000)).toBe(true);
    expect(await until(() => fixture.activeStreams() === 0, 5_000)).toBe(true);

    // 3. Re-opening on the single-slot (`maxStreamProducers: 1`) worker proves zero leaked slots.
    const followUp = await fixture.readerFetch('http://owner.invalid/watch/events', {
      method: 'POST',
      body: JSON.stringify({ mode: 'owner-window', cursor: 0 }),
    });
    const lines = (await followUp.text()).trim().split('\n');
    expect(lines).toHaveLength(3);
  } finally {
    await fixture.stop();
  }
}, 20_000);

test('cursor-resume across lifetimeMs boundary loses zero frames and leaks zero producers', async () => {
  const fixture = await startWatchFixture({ maxInflight: 2, maxStreamProducers: 1 });
  try {
    // 1. Executor-side lifetimeMs expiry (`events.window` lifetimeMs: 250) delivers frames 1..3,
    //    settles with `timeout`, aborts owner request.signal, and frees the single producer slot.
    const firstRes = await fixture.readerFetch('http://owner.invalid/watch/window', {
      method: 'POST',
      body: JSON.stringify({ mode: 'executor-window', cursor: 0 }),
    });
    const reader1 = firstRes.body?.getReader();
    if (reader1 === undefined) throw new Error('expected streaming body');
    const seen: number[] = [];
    let terminalError: unknown;
    try {
      while (true) {
        const next = await reader1.read();
        if (next.done) break;
        for (const line of decoder.decode(next.value).trim().split('\n')) {
          if (line.length === 0) continue;
          const parsed = z
            .strictObject({ seq: z.number(), cursor: z.number() })
            .parse(JSON.parse(line));
          seen.push(parsed.seq);
        }
      }
    } catch (error) {
      terminalError = error;
    }
    expect(seen).toEqual([1, 2, 3]);
    expect(terminalError).toBeInstanceOf(WireServiceError);
    expect(terminalError).toMatchObject({ outcome: { code: 'timeout' } });
    expect(await until(() => fixture.activeStreams() === 0, 5_000)).toBe(true);

    // 2. Immediate cursor-resume from `cursor: 3` on `maxStreamProducers: 1` delivers 4..6 cleanly.
    const resumed = await fixture.readerFetch('http://owner.invalid/watch/window', {
      method: 'POST',
      body: JSON.stringify({ mode: 'owner-window', cursor: 3 }),
    });
    const resumedLines = (await resumed.text())
      .trim()
      .split('\n')
      .map((line) =>
        z.strictObject({ seq: z.number(), cursor: z.number() }).parse(JSON.parse(line)),
      );
    expect(resumedLines.map((item) => item.seq)).toEqual([4, 5, 6]);
    expect(await until(() => fixture.activeStreams() === 0, 5_000)).toBe(true);
  } finally {
    await fixture.stop();
  }
}, 20_000);
