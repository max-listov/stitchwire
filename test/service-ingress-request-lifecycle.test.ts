import { expect, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { defineContract } from 'stitchkit';
import { createServer, createUnixClientTransport, implement } from 'stitchkit/server';
import { z } from 'zod';
import { createServiceIngress } from '../packages/client/src/server.ts';
import { MAX_STREAM_TIMEOUT_MS } from '../packages/contracts/src/protocol/bounds.ts';
import { ServiceDescriptorSchema } from '../packages/contracts/src/service/policy-schema.ts';
import { until } from './support.ts';

/**
 * Falsification-first regression suite for `createServiceIngress` request lifecycle inheritance.
 *
 * `createServiceIngress` constructs a synthetic `forwarded = new Request(...)` for the owner's
 * StitchKit handler. Even when the runtime `server` handle is forwarded to `handler(forwarded, server)`,
 * without inheriting the outer Bun/StitchKit `Request` lifecycle (`inheritRequestLifecycle(outer, forwarded)`):
 *   1. `applyIdleTimeout(server, forwarded, 0)` misses Bun's original `Request`, so Bun drops a
 *      silent service stream once `idleTimeout` fires (1 s here, 10 s default on TCP).
 *   2. `ownHttpStream(forwarded, stream)` misses StitchKit's `WeakMap<Request>` entry created by
 *      `createServerLifecycle`, so `server.shutdown()` cannot cancel the stream and escalates to
 *      `outcome: 'forced'` on both TCP and Unix sockets.
 */

const WatchItemSchema = z.strictObject({ seq: z.number().int() });

const watchContract = defineContract(
  { prefix: '/watch', scope: 'public' },
  {
    follow: {
      method: 'POST',
      path: '/follow',
      desc: 'Follow synthetic silent watch stream',
      effect: 'read',
      input: z.strictObject({ delayMs: z.number().int().min(0).max(10_000) }),
      stream: {
        item: WatchItemSchema,
        // Keep heartbeat past the silence window so Bun's idleTimeout is genuinely exercised.
        heartbeatMs: 60_000,
        lifetimeMs: MAX_STREAM_TIMEOUT_MS,
      },
    },
  },
);

const descriptor = ServiceDescriptorSchema.parse({
  service: 'example.lifecycle',
  revision: '1',
  maxInflight: 4,
  operations: [
    {
      id: 'follow',
      path: '/watch/follow',
      effect: 'read',
      limits: { requestBytes: 4096, responseBytes: 4 * 1024 * 1024, timeoutMs: 5_000 },
      response: { kind: 'stream', lifetimeMs: MAX_STREAM_TIMEOUT_MS },
    },
  ],
});

/** Exceeds Bun's 4 s uWebSockets idleTimeout sweep when `idleTimeout: 1` is configured. */
const SILENT_WINDOW_MS = 4_500;

function makeService(state: { opened: number; closed: number }) {
  return implement(watchContract, {
    follow: ({ input, signal }) => ({
      async *[Symbol.asyncIterator]() {
        state.opened += 1;
        try {
          yield { seq: 1 };
          if (input.delayMs > 0) {
            await new Promise<void>((resolve) => {
              const timer = setTimeout(resolve, input.delayMs);
              const onAbort = () => {
                clearTimeout(timer);
                resolve();
              };
              if (signal.aborted) onAbort();
              else signal.addEventListener('abort', onAbort, { once: true });
            });
            if (signal.aborted) return;
            yield { seq: 2 };
          } else {
            await new Promise<void>((resolve) => {
              if (signal.aborted) resolve();
              else signal.addEventListener('abort', () => resolve(), { once: true });
            });
          }
        } finally {
          state.closed += 1;
        }
      },
    }),
  });
}

function envelopeBody(delayMs: number): string {
  return JSON.stringify({
    v: 1,
    id: crypto.randomUUID(),
    caller: 'reader',
    service: descriptor.service,
    revision: descriptor.revision,
    operation: 'follow',
    payload: JSON.stringify({ delayMs }),
  });
}

test('positive control: direct StitchKit createServer keeps silent stream alive past idleTimeout: 1 and shuts down cleanly', async () => {
  const state = { opened: 0, closed: 0 };
  const server = createServer({
    services: [makeService(state)],
    port: 0,
    hostname: '127.0.0.1',
    // Short idleTimeout (1 s) proves `applyIdleTimeout(server, req, 0)` disarms Bun's timer on the real Request.
    bun: { idleTimeout: 1 },
  });
  try {
    const response = await fetch(`${server.url}/watch/follow`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ delayMs: SILENT_WINDOW_MS }),
    });
    expect(response.status).toBe(200);
    const body = await response.text();
    expect(body.trim().split('\n')).toEqual([
      '{"type":"data","data":{"seq":1}}',
      '{"type":"data","data":{"seq":2}}',
      '{"type":"end"}',
    ]);

    const held = await fetch(`${server.url}/watch/follow`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ delayMs: 0 }),
    });
    const reader = held.body?.getReader();
    if (reader === undefined) throw new Error('expected streaming body');
    const first = await reader.read();
    expect(first.done).toBe(false);
    expect(new TextDecoder().decode(first.value)).toContain('{"seq":1}');

    const shutdown = await server.shutdown({ gracePeriodMs: 400, forceTimeoutMs: 1_000 });
    expect(shutdown.outcome).toBe('clean');
    expect(await until(() => state.closed === 2, 2_000)).toBe(true);
    reader.releaseLock();
  } finally {
    await server.shutdown({ gracePeriodMs: 100, forceTimeoutMs: 500 });
  }
}, 15_000);

test('createServiceIngress keeps silent service stream alive past Bun idleTimeout: 1', async () => {
  const state = { opened: 0, closed: 0 };
  const server = createServer({
    services: [makeService(state)],
    wrapFetch: (handler) => createServiceIngress({ descriptor, handler }),
    port: 0,
    hostname: '127.0.0.1',
    // Short idleTimeout (1 s): without inheriting outer Request lifecycle, `applyIdleTimeout` misses Bun's
    // original Request and Bun resets the silent stream on its idle sweep.
    bun: { idleTimeout: 1 },
  });
  try {
    const response = await fetch(`${server.url}/invoke`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: envelopeBody(SILENT_WINDOW_MS),
    });
    expect(response.status).toBe(200);
    const body = await response.text();
    expect(body.trim().split('\n')).toEqual([
      '{"type":"data","data":{"seq":1}}',
      '{"type":"data","data":{"seq":2}}',
      '{"type":"end"}',
    ]);
  } finally {
    await server.shutdown({ gracePeriodMs: 100, forceTimeoutMs: 500 });
  }
}, 15_000);

test('createServiceIngress registers active Unix streams with server.shutdown() for clean drain (no forced shutdown)', async () => {
  const root = await mkdtemp('/tmp/wire-lc-shd-');
  const socketPath = join(root, 's.sock');
  const state = { opened: 0, closed: 0 };
  const server = createServer({
    services: [makeService(state)],
    wrapFetch: (handler) => createServiceIngress({ descriptor, handler }),
    unix: { path: socketPath, mode: 0o600 },
  });
  const transport = createUnixClientTransport({
    socketPath,
    headersTimeoutMs: 5_000,
    responseBodyMode: 'streaming',
  });
  try {
    const held = await transport.fetch('http://owner.invalid/invoke', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: envelopeBody(0),
    });
    expect(held.status).toBe(200);
    const reader = held.body?.getReader();
    if (reader === undefined) throw new Error('expected streaming body');
    const first = await reader.read();
    expect(first.done).toBe(false);
    expect(new TextDecoder().decode(first.value)).toContain('{"seq":1}');

    // Without inheriting outer Request lifecycle, `ownHttpStream(forwarded, ...)` misses the
    // outer Request WeakMap entry, so shutdown waits until gracePeriodMs expires and forces close.
    const shutdown = await server.shutdown({ gracePeriodMs: 300, forceTimeoutMs: 1_000 });
    expect(shutdown.outcome).toBe('clean');
    expect(await until(() => state.closed === 1, 2_000)).toBe(true);
    reader.releaseLock();
  } finally {
    await transport.close();
    await server.shutdown({ gracePeriodMs: 100, forceTimeoutMs: 500 });
    await rm(root, { recursive: true, force: true });
  }
}, 15_000);
