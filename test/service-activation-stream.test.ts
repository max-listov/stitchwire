import { expect, test } from 'bun:test';
import {
  SERVICE_MAX_RESPONSE_BYTES,
  SERVICE_MAX_TIMEOUT_MS,
} from '../packages/contracts/src/service/contracts.ts';
import { ServiceDescriptorSchema } from '../packages/contracts/src/service/policy-schema.ts';
import { startDoorStand } from './door-stand.ts';

for (const [opening, lifetime, headersDelay] of [
  [1000, 30000, 0],
  [30000, 1000, 1100],
]) {
  test(`activated stream preserves both opening ${opening} and lifetime ${lifetime} through SDK/broker/agent/owner`, async () => {
    if (opening === undefined || lifetime === undefined || headersDelay === undefined)
      throw new Error('invalid control');
    const descriptor = ServiceDescriptorSchema.parse({
      service: 'example.feed',
      revision: '1',
      maxInflight: 1,
      operations: [
        {
          id: 'follow',
          path: '/follow',
          effect: 'read',
          limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: opening },
          response: { kind: 'stream', lifetimeMs: lifetime },
        },
      ],
    });
    let reached = 0;
    const stand = await startDoorStand({
      descriptor,
      activatePolicy: true,
      owner: async () => {
        reached++;
        await Bun.sleep(headersDelay);
        return new Response('ready\n', {
          headers: { 'content-type': 'application/x-ndjson' },
        });
      },
    });
    try {
      expect(stand.policy.namespaces).toEqual(['retained.']);
      expect(stand.policy.descriptors[0]?.endsWith('/retained-declaration.json')).toBe(
        true,
      );
      expect(stand.policy.bindings[0]?.limits.timeoutMs).toBe(
        Math.max(opening, lifetime),
      );
      expect(stand.policy.bindings[0]?.streamLimits).toBeUndefined();
      const response = await stand.post('/follow');
      expect(response.status).toBe(200);
      expect(await response.text()).toBe('ready\n');
      expect(reached).toBe(1);
      const refused = stand.wire.stream({
        to: 'worker',
        source: {
          kind: 'service',
          service: descriptor.service,
          revision: '1',
          operation: 'follow',
          payload: '{}',
        },
        timeoutMs: Math.max(opening, lifetime) + 10000,
      });
      const terminal = await refused.next();
      expect(terminal.value).toMatchObject({
        kind: 'error',
        frame: { refusal: 'request' },
      });
      await refused.return?.();
      expect(reached).toBe(1);
    } finally {
      await stand.stop();
    }
  }, 10000);
}

test('activating a descriptor with >1 MiB and >30 s stream op splits unary limits and streamLimits', async () => {
  const streamResponseBytes = 4 * 1024 * 1024;
  const streamLifetimeMs = 120_000;
  const descriptor = ServiceDescriptorSchema.parse({
    service: 'example.mixed',
    revision: '1',
    maxInflight: 2,
    operations: [
      {
        id: 'export',
        path: '/export',
        effect: 'read',
        limits: {
          requestBytes: 1024,
          responseBytes: streamResponseBytes,
          timeoutMs: 10_000,
        },
        response: { kind: 'stream', lifetimeMs: streamLifetimeMs },
      },
      {
        id: 'ping',
        path: '/ping',
        effect: 'read',
        limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5_000 },
        response: { kind: 'unary' },
      },
    ],
  });
  // Transfer 1.25 MiB (strictly > SERVICE_MAX_RESPONSE_BYTES) to prove activated streamLimits work end-to-end.
  const chunkSize = 16 * 1024;
  const chunkCount = 80;
  const expectedStreamBytes = chunkSize * chunkCount;
  expect(expectedStreamBytes).toBeGreaterThan(SERVICE_MAX_RESPONSE_BYTES);
  const encodedChunk = new TextEncoder().encode(`${'s'.repeat(chunkSize - 1)}\n`);

  const stand = await startDoorStand({
    descriptor,
    activatePolicy: true,
    owner: (request) => {
      if (new URL(request.url).pathname === '/ping') return Response.json({ ok: true });
      return new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            for (let index = 0; index < chunkCount; index += 1)
              controller.enqueue(encodedChunk);
            controller.close();
          },
        }),
        { headers: { 'content-type': 'application/x-ndjson' } },
      );
    },
  });
  try {
    const binding = stand.policy.bindings[0];
    expect(binding?.limits).toEqual({
      requestBytes: 1024,
      responseBytes: 4096,
      timeoutMs: 10_000,
    });
    expect(binding?.limits.responseBytes).toBeLessThanOrEqual(SERVICE_MAX_RESPONSE_BYTES);
    expect(binding?.limits.timeoutMs).toBeLessThanOrEqual(SERVICE_MAX_TIMEOUT_MS);
    expect(binding?.streamLimits).toEqual({
      responseBytes: streamResponseBytes,
      lifetimeMs: streamLifetimeMs,
    });

    const ping = await stand.post('/ping');
    expect(ping.status).toBe(200);
    expect(await ping.json()).toEqual({ ok: true });

    const streamed = await stand.post('/export');
    expect(streamed.status).toBe(200);
    expect(Buffer.byteLength(await streamed.text())).toBe(expectedStreamBytes);

    const refused = stand.wire.stream({
      to: 'worker',
      source: {
        kind: 'service',
        service: descriptor.service,
        revision: '1',
        operation: 'export',
        payload: '{}',
      },
      timeoutMs: streamLifetimeMs + 10_000,
    });
    const terminal = await refused.next();
    expect(terminal.value).toMatchObject({
      kind: 'error',
      frame: { refusal: 'request' },
    });
    await refused.return?.();
  } finally {
    await stand.stop();
  }
}, 20_000);

test('activating a stream-only descriptor above unary ceilings clamps binding.limits and emits streamLimits', async () => {
  const streamResponseBytes = 4 * 1024 * 1024;
  const streamLifetimeMs = 120_000;
  const descriptor = ServiceDescriptorSchema.parse({
    service: 'example.stream-only',
    revision: '1',
    maxInflight: 1,
    operations: [
      {
        id: 'export',
        path: '/export',
        effect: 'read',
        limits: {
          requestBytes: 1024,
          responseBytes: streamResponseBytes,
          timeoutMs: 10_000,
        },
        response: { kind: 'stream', lifetimeMs: streamLifetimeMs },
      },
    ],
  });
  const stand = await startDoorStand({
    descriptor,
    activatePolicy: true,
    owner: () =>
      new Response('stream-ok\n', {
        headers: { 'content-type': 'application/x-ndjson' },
      }),
  });
  try {
    const binding = stand.policy.bindings[0];
    expect(binding?.limits).toEqual({
      requestBytes: 1024,
      responseBytes: SERVICE_MAX_RESPONSE_BYTES,
      timeoutMs: 10_000,
    });
    expect(binding?.streamLimits).toEqual({
      responseBytes: streamResponseBytes,
      lifetimeMs: streamLifetimeMs,
    });
    const response = await stand.post('/export');
    expect(response.status).toBe(200);
    expect(await response.text()).toBe('stream-ok\n');
  } finally {
    await stand.stop();
  }
}, 20_000);
