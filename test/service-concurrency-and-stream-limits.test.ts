import { expect, spyOn, test } from 'bun:test';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { bindUnixSocket } from 'stitchkit/files';
import { ZodError } from 'zod';
import {
  createServiceFetch,
  createWireClient,
  WireServiceError,
} from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import {
  MAX_STREAM_TIMEOUT_MS,
  MAX_STREAM_TOTAL_BYTES,
  MAX_STREAM_WINDOW_BYTES,
} from '../packages/contracts/src/protocol/bounds.ts';
import {
  SERVICE_MAX_INFLIGHT,
  SERVICE_MAX_RESPONSE_BYTES,
  SERVICE_MAX_TIMEOUT_MS,
  ServiceOutcomeSchema,
  type ServiceResult,
  type ServiceRoute,
} from '../packages/contracts/src/service/contracts.ts';
import {
  ServiceBindingSchema,
  type ServiceDescriptor,
  ServiceDescriptorSchema,
  type ServiceGrant,
  ServiceOperationSchema,
  ServicePolicySchema,
} from '../packages/contracts/src/service/policy-schema.ts';
import { ClientOptionsSchema } from '../packages/local-client/src/options.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import {
  ServiceRouter,
  type ServiceRouterAdmission,
} from '../packages/runtime/src/service/broker.ts';
import { resolveService } from '../packages/runtime/src/service/policy.ts';
import { brokerConfig, freePort, waitConnected } from './support.ts';

const OK_RESPONSE = ServiceOutcomeSchema.parse({
  status: 'response',
  delivery: 'received',
  httpStatus: 200,
  payload: '{"ok":true}',
});

function routeFor(from: string, overrides: Partial<ServiceRoute> = {}): ServiceRoute {
  return {
    id: crypto.randomUUID(),
    from,
    to: 'worker',
    service: 'example.service',
    revision: '1',
    operation: 'read',
    payload: '{}',
    timeoutMs: 5_000,
    ...overrides,
  };
}

function makeRouter(callers: readonly string[], admission?: ServiceRouterAdmission) {
  const grants: ServiceGrant[] = callers.map((caller) => ({
    caller,
    target: 'worker',
    service: 'example.service',
    scope: { kind: 'service-read' },
  }));
  const dispatched: ServiceRoute[] = [];
  const results: ServiceResult[] = [];
  const router = new ServiceRouter(
    () => grants,
    {
      target: () => 'worker-socket',
      invoke: (_socket, call) => {
        dispatched.push(call);
      },
      result: (_socket, result) => {
        results.push(result);
      },
      cancel: () => {},
      audit: () => {},
    },
    () => null,
    admission,
  );
  return { router, dispatched, results };
}

test('ServiceRouter admits 16+ concurrent calls per caller and >32 distinct callers, while enforcing configured ceilings', () => {
  const defaults = BrokerConfigSchema.parse({
    nodes: [{ id: 'reader', tokenSha256s: ['a'.repeat(64)] }],
  });
  expect(defaults.admission.maxServiceCallsTotal).toBe(256);
  expect(defaults.admission.maxServiceCallsPerCaller).toBe(64);
  expect(defaults.admission.maxStreamWindowBytes).toBe(MAX_STREAM_WINDOW_BYTES);
  expect(
    ClientOptionsSchema.parse({ socketPath: '/tmp/wire.sock' }).maxConcurrentRequests,
  ).toBe(64);
  expect(
    BrokerConfigSchema.safeParse({
      nodes: [{ id: 'reader', tokenSha256s: ['a'.repeat(64)] }],
      admission: { maxServiceCallsTotal: 0 },
    }).success,
  ).toBe(false);
  expect(
    BrokerConfigSchema.safeParse({
      nodes: [{ id: 'reader', tokenSha256s: ['a'.repeat(64)] }],
      admission: { maxServiceCallsPerCaller: 1_025 },
    }).success,
  ).toBe(false);

  // Default ServiceRouter admits 20 simultaneous calls from a single caller with zero capacity refusals.
  const single = makeRouter(['reader']);
  try {
    const calls = Array.from({ length: 20 }, () => routeFor('reader'));
    for (const call of calls) single.router.call('reader-socket', 'reader', call);
    expect(single.dispatched).toHaveLength(20);
    expect(single.results).toHaveLength(0);
    for (const call of calls) {
      single.router.result('worker-socket', {
        id: call.id,
        from: 'worker',
        outcome: OK_RESPONSE,
      });
    }
    expect(single.results).toHaveLength(20);
    expect(single.results.every((entry) => entry.outcome.status === 'response')).toBe(
      true,
    );
  } finally {
    single.router.stop();
  }

  // With declaredNodes > 32, 40 distinct callers are all admitted simultaneously without key-table refusal.
  const roster = Array.from({ length: 40 }, (_, index) => `caller-${index}`);
  const wide = makeRouter(roster, {
    maxServiceCallsTotal: 256,
    maxServiceCallsPerCaller: 64,
    declaredNodes: roster.length,
  });
  try {
    const calls = roster.map((caller) => routeFor(caller));
    for (const [index, call] of calls.entries()) {
      wide.router.call(`socket-${index}`, call.from, call);
    }
    expect(wide.dispatched).toHaveLength(40);
    expect(wide.results).toHaveLength(0);
    for (const call of calls) {
      wide.router.result('worker-socket', {
        id: call.id,
        from: 'worker',
        outcome: OK_RESPONSE,
      });
    }
    expect(wide.results).toHaveLength(40);
    expect(wide.results.every((entry) => entry.outcome.status === 'response')).toBe(true);
  } finally {
    wide.router.stop();
  }

  // Negative controls: explicit per-caller and total ceilings still refuse excess calls with `capacity`.
  const bounded = makeRouter(['caller-a', 'caller-b'], {
    maxServiceCallsTotal: 6,
    maxServiceCallsPerCaller: 4,
    declaredNodes: 2,
  });
  try {
    const callerACalls = Array.from({ length: 4 }, () => routeFor('caller-a'));
    for (const call of callerACalls) bounded.router.call('sock-a', 'caller-a', call);
    expect(bounded.dispatched).toHaveLength(4);

    // 5th concurrent call from caller-a hits per-caller ceiling.
    const overPerCaller = routeFor('caller-a');
    bounded.router.call('sock-a', 'caller-a', overPerCaller);
    expect(bounded.dispatched).toHaveLength(4);
    expect(bounded.results.at(-1)).toMatchObject({
      id: overPerCaller.id,
      outcome: {
        status: 'failure',
        code: 'capacity',
        delivery: 'not-dispatched',
        refusal: 'capacity',
      },
    });

    // caller-b still gets up to the global ceiling (4 + 2 = 6).
    const callerBCalls = Array.from({ length: 2 }, () => routeFor('caller-b'));
    for (const call of callerBCalls) bounded.router.call('sock-b', 'caller-b', call);
    expect(bounded.dispatched).toHaveLength(6);

    // 7th concurrent call across all callers hits the global ceiling.
    const overTotal = routeFor('caller-b');
    bounded.router.call('sock-b', 'caller-b', overTotal);
    expect(bounded.dispatched).toHaveLength(6);
    expect(bounded.results.at(-1)).toMatchObject({
      id: overTotal.id,
      outcome: {
        status: 'failure',
        code: 'capacity',
        delivery: 'not-dispatched',
        refusal: 'capacity',
      },
    });

    // Settling one call releases both global and per-caller slots.
    const settled = callerACalls[0];
    if (settled === undefined) throw new Error('missing call fixture');
    bounded.router.result('worker-socket', {
      id: settled.id,
      from: 'worker',
      outcome: OK_RESPONSE,
    });
    const replacement = routeFor('caller-a');
    bounded.router.call('sock-a', 'caller-a', replacement);
    expect(bounded.dispatched).toHaveLength(7);
  } finally {
    bounded.router.stop();
  }
});

test('broker, agents and client serve 16 concurrent unary calls without capacity and honor broker per-caller admission', async () => {
  const root = await mkdtemp('/tmp/wire-service-concurrency-');
  const ownerSocket = `${root}/owner.sock`;
  const descriptorPath = `${root}/descriptor.json`;
  const descriptor: ServiceDescriptor = ServiceDescriptorSchema.parse({
    service: 'example.concurrent',
    revision: '1',
    maxInflight: 32,
    operations: [
      {
        id: 'hold',
        path: '/concurrent/hold',
        effect: 'read',
        limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 10_000 },
        response: { kind: 'unary' },
      },
    ],
  });

  // Deterministic barrier: holds every arriving request until `targetInFlight` calls are simultaneously
  // inside the owner handler, proving real end-to-end concurrency without sleeps or duration assertions.
  let targetInFlight = 16;
  let activeCount = 0;
  let allEntered = Promise.withResolvers<void>();
  let releaseBarrier = Promise.withResolvers<void>();

  const owner = bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      fetch: createServiceIngress({
        descriptor,
        handler: async (request) => {
          const body = await request.text();
          activeCount += 1;
          if (activeCount >= targetInFlight) allEntered.resolve();
          await releaseBarrier.promise;
          return new Response(body, {
            status: 200,
            headers: { 'content-type': 'application/json' },
          });
        },
      }),
    }),
  );

  await writeFile(descriptorPath, JSON.stringify(descriptor));
  const grant: ServiceGrant = {
    caller: 'reader',
    target: 'worker',
    service: descriptor.service,
    scope: { kind: 'service-read' },
  };
  const policy = ServicePolicySchema.parse({
    bindings: [
      {
        service: descriptor.service,
        descriptorPath,
        socketPath: ownerSocket,
        endpointPath: '/invoke',
        maxInflight: 32,
        limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 10_000 },
      },
    ],
    grants: [grant],
  });
  const token = 'concurrency-test-token'.padEnd(40, 'x');
  const port = freePort();
  const broker = await startBroker(
    brokerConfig({ reader: token, worker: token }, { port, serviceGrants: [grant] }),
  );
  const brokers = [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }];
  const worker = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      brokers,
      services: policy,
      agentSocket: `${root}/worker.sock`,
    }),
  );
  const reader = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'reader',
      brokers,
      agentSocket: `${root}/reader.sock`,
    }),
  );
  const wire = createWireClient({ socketPath: `${root}/reader.sock` });
  const serviceFetch = createServiceFetch(wire, {
    to: 'worker',
    baseUrl: 'http://owner.invalid',
    descriptor,
  });

  // Second broker with an explicit tight `maxServiceCallsPerCaller: 2` ceiling as the live negative control.
  const tightPort = freePort();
  const tightBroker = await startBroker(
    brokerConfig(
      { reader: token, worker: token },
      {
        port: tightPort,
        serviceGrants: [grant],
        admission: { maxServiceCallsTotal: 4, maxServiceCallsPerCaller: 2 },
      },
    ),
  );
  const tightBrokers = [{ id: 'primary', url: `http://127.0.0.1:${tightPort}`, token }];
  const tightWorker = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      brokers: tightBrokers,
      services: policy,
      agentSocket: `${root}/tight-worker.sock`,
    }),
  );
  const tightReader = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'reader',
      brokers: tightBrokers,
      agentSocket: `${root}/tight-reader.sock`,
    }),
  );
  const tightWire = createWireClient({ socketPath: `${root}/tight-reader.sock` });
  const tightFetch = createServiceFetch(tightWire, {
    to: 'worker',
    baseUrl: 'http://owner.invalid',
    descriptor,
  });

  try {
    await waitConnected(reader, worker);
    const pending = Array.from({ length: 16 }, (_, index) =>
      serviceFetch('http://owner.invalid/concurrent/hold', {
        method: 'POST',
        body: JSON.stringify({ index }),
      }).then((response) => response.json()),
    );
    await allEntered.promise;
    releaseBarrier.resolve();
    const responses = await Promise.all(pending);
    expect(responses).toEqual(Array.from({ length: 16 }, (_, index) => ({ index })));

    await waitConnected(tightReader, tightWorker);
    targetInFlight = 2;
    activeCount = 0;
    allEntered = Promise.withResolvers<void>();
    releaseBarrier = Promise.withResolvers<void>();

    const admitted = [0, 1].map((index) =>
      tightFetch('http://owner.invalid/concurrent/hold', {
        method: 'POST',
        body: JSON.stringify({ index }),
      }).then((response) => response.json()),
    );
    await allEntered.promise;

    const refused = await tightFetch('http://owner.invalid/concurrent/hold', {
      method: 'POST',
      body: JSON.stringify({ index: 2 }),
    }).then(
      () => undefined,
      (error: unknown) => error,
    );
    releaseBarrier.resolve();
    expect(await Promise.all(admitted)).toEqual([{ index: 0 }, { index: 1 }]);
    expect(refused).toBeInstanceOf(WireServiceError);
    expect(refused).toMatchObject({
      outcome: {
        status: 'failure',
        code: 'capacity',
        delivery: 'not-dispatched',
        refusal: 'capacity',
      },
    });
  } finally {
    releaseBarrier.resolve();
    wire.close();
    tightWire.close();
    await reader.stop();
    await worker.stop();
    await broker.stop();
    await tightReader.stop();
    await tightWorker.stop();
    await tightBroker.stop();
    owner.stop(true);
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);

test('service-stream schemas and resolveService allow multi-megabyte/multi-minute streams while preserving unary caps', () => {
  const streamOperation = {
    id: 'export',
    path: '/data/export',
    effect: 'read' as const,
    limits: { requestBytes: 1024, responseBytes: 4 * 1024 * 1024, timeoutMs: 10_000 },
    response: { kind: 'stream' as const, lifetimeMs: 120_000, idleTimeoutMs: 60_000 },
  };
  const unaryOperation = {
    id: 'ping',
    path: '/data/ping',
    effect: 'read' as const,
    limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5_000 },
    response: { kind: 'unary' as const },
  };
  expect(ServiceOperationSchema.safeParse(streamOperation).success).toBe(true);
  expect(
    ServiceOperationSchema.safeParse({
      ...streamOperation,
      limits: {
        requestBytes: 1024,
        responseBytes: MAX_STREAM_TOTAL_BYTES,
        timeoutMs: SERVICE_MAX_TIMEOUT_MS,
      },
      response: {
        kind: 'stream',
        lifetimeMs: MAX_STREAM_TIMEOUT_MS,
        idleTimeoutMs: MAX_STREAM_TIMEOUT_MS,
      },
    }).success,
  ).toBe(true);

  // Stream opening timeout still caps at SERVICE_MAX_TIMEOUT_MS, and stream response/lifetime cap at protocol bounds.
  expect(
    ServiceOperationSchema.safeParse({
      ...streamOperation,
      limits: { ...streamOperation.limits, timeoutMs: SERVICE_MAX_TIMEOUT_MS + 1 },
    }).success,
  ).toBe(false);
  expect(
    ServiceOperationSchema.safeParse({
      ...streamOperation,
      limits: { ...streamOperation.limits, responseBytes: MAX_STREAM_TOTAL_BYTES + 1 },
    }).success,
  ).toBe(false);
  expect(
    ServiceOperationSchema.safeParse({
      ...streamOperation,
      response: { kind: 'stream', lifetimeMs: MAX_STREAM_TIMEOUT_MS + 1 },
    }).success,
  ).toBe(false);
  expect(
    ServiceOperationSchema.safeParse({
      ...streamOperation,
      response: { kind: 'stream', idleTimeoutMs: MAX_STREAM_TIMEOUT_MS + 1 },
    }).success,
  ).toBe(false);

  // Negative controls: unary operations MUST STILL fail above 1 MiB responseBytes or 30 s timeoutMs.
  const oversizeUnary = ServiceOperationSchema.safeParse({
    ...unaryOperation,
    limits: { ...unaryOperation.limits, responseBytes: SERVICE_MAX_RESPONSE_BYTES + 1 },
  });
  expect(oversizeUnary.success).toBe(false);
  if (!oversizeUnary.success) {
    expect(
      oversizeUnary.error.issues.some(
        (issue) => issue.path.join('.') === 'limits.responseBytes',
      ),
    ).toBe(true);
  }
  expect(
    ServiceOperationSchema.safeParse({
      ...unaryOperation,
      limits: { ...unaryOperation.limits, timeoutMs: SERVICE_MAX_TIMEOUT_MS + 1 },
    }).success,
  ).toBe(false);

  const descriptor = ServiceDescriptorSchema.parse({
    service: 'example.stream',
    revision: '1',
    maxInflight: SERVICE_MAX_INFLIGHT,
    operations: [streamOperation, unaryOperation],
  });
  const bindingWithStreamLimits = ServiceBindingSchema.parse({
    service: 'example.stream',
    descriptorPath: '/run/example/descriptor.json',
    socketPath: '/run/example/owner.sock',
    endpointPath: '/invoke',
    maxInflight: SERVICE_MAX_INFLIGHT,
    limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5_000 },
    streamLimits: { responseBytes: 4 * 1024 * 1024, lifetimeMs: 120_000 },
  });
  expect(
    ServiceBindingSchema.safeParse({
      ...bindingWithStreamLimits,
      streamLimits: { responseBytes: MAX_STREAM_TOTAL_BYTES + 1, lifetimeMs: 120_000 },
    }).success,
  ).toBe(false);
  expect(
    ServiceBindingSchema.safeParse({
      ...bindingWithStreamLimits,
      streamLimits: {
        responseBytes: 4 * 1024 * 1024,
        lifetimeMs: MAX_STREAM_TIMEOUT_MS + 1,
      },
    }).success,
  ).toBe(false);

  const grant: ServiceGrant = {
    caller: 'reader',
    target: 'worker',
    service: 'example.stream',
    scope: { kind: 'service-read' },
  };
  const policyWithStreamLimits = ServicePolicySchema.parse({
    bindings: [bindingWithStreamLimits],
    grants: [grant],
  });
  const streamResolved = resolveService(
    policyWithStreamLimits,
    'worker',
    routeFor('reader', {
      service: 'example.stream',
      operation: 'export',
      timeoutMs: 120_000,
    }),
    descriptor,
  );
  expect(streamResolved).toMatchObject({
    accepted: true,
    limits: { responseBytes: 4 * 1024 * 1024, timeoutMs: 120_000 },
  });
  expect(
    resolveService(
      policyWithStreamLimits,
      'worker',
      routeFor('reader', {
        service: 'example.stream',
        operation: 'export',
        timeoutMs: 120_001,
      }),
      descriptor,
    ),
  ).toEqual({ accepted: false, code: 'invalid-request' });

  // Unary operations on the same binding never inherit streamLimits.
  const unaryResolved = resolveService(
    policyWithStreamLimits,
    'worker',
    routeFor('reader', {
      service: 'example.stream',
      operation: 'ping',
      timeoutMs: 5_000,
    }),
    descriptor,
  );
  expect(unaryResolved).toMatchObject({
    accepted: true,
    limits: { responseBytes: 4096, timeoutMs: 5_000 },
  });
  expect(
    resolveService(
      policyWithStreamLimits,
      'worker',
      routeFor('reader', {
        service: 'example.stream',
        operation: 'ping',
        timeoutMs: 5_001,
      }),
      descriptor,
    ),
  ).toEqual({ accepted: false, code: 'invalid-request' });

  // Backward compatibility: omitting streamLimits falls back to binding.limits for stream operations too.
  const { streamLimits: _omitted, ...bindingWithoutStreamLimits } =
    bindingWithStreamLimits;
  const fallbackPolicy = ServicePolicySchema.parse({
    bindings: [bindingWithoutStreamLimits],
    grants: [grant],
  });
  expect(
    resolveService(
      fallbackPolicy,
      'worker',
      routeFor('reader', {
        service: 'example.stream',
        operation: 'export',
        timeoutMs: 5_000,
      }),
      descriptor,
    ),
  ).toMatchObject({
    accepted: true,
    limits: { responseBytes: 4096, timeoutMs: 5_000 },
  });
  expect(
    resolveService(
      fallbackPolicy,
      'worker',
      routeFor('reader', {
        service: 'example.stream',
        operation: 'export',
        timeoutMs: 5_001,
      }),
      descriptor,
    ),
  ).toEqual({ accepted: false, code: 'invalid-request' });
});

test('service-stream transfers >1 MiB end-to-end through broker and client using streamLimits', async () => {
  const root = await mkdtemp('/tmp/wire-service-stream-large-');
  const ownerSocket = `${root}/owner.sock`;
  const descriptorPath = `${root}/descriptor.json`;
  const descriptor = ServiceDescriptorSchema.parse({
    service: 'example.bulk',
    revision: '1',
    maxInflight: 4,
    operations: [
      {
        id: 'bulk-read',
        path: '/bulk/read',
        effect: 'read',
        limits: { requestBytes: 1024, responseBytes: 4 * 1024 * 1024, timeoutMs: 10_000 },
        response: { kind: 'stream', lifetimeMs: 120_000 },
      },
      {
        id: 'capped-read',
        path: '/bulk/capped',
        effect: 'read',
        limits: { requestBytes: 1024, responseBytes: 1_200_000, timeoutMs: 10_000 },
        response: { kind: 'stream', lifetimeMs: 120_000 },
      },
      {
        id: 'ping',
        path: '/bulk/ping',
        effect: 'read',
        limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5_000 },
        response: { kind: 'unary' },
      },
    ],
  });

  // 1.5 MiB payload split across 96 chunks of 16 KiB each (strictly above SERVICE_MAX_RESPONSE_BYTES = 1 MiB).
  const chunkSize = 16 * 1024;
  const chunkCount = 96;
  const expectedBytes = chunkSize * chunkCount;
  expect(expectedBytes).toBeGreaterThan(SERVICE_MAX_RESPONSE_BYTES);
  const encoder = new TextEncoder();
  const line = `${'x'.repeat(chunkSize - 1)}\n`;
  const encodedLine = encoder.encode(line);
  expect(encodedLine.byteLength).toBe(chunkSize);

  const owner = bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      fetch: createServiceIngress({
        descriptor,
        handler: (request) => {
          const { pathname } = new URL(request.url);
          if (pathname === '/bulk/ping') {
            return Response.json({ ok: true });
          }
          return new Response(
            new ReadableStream<Uint8Array>({
              start(controller) {
                for (let index = 0; index < chunkCount; index += 1) {
                  controller.enqueue(encodedLine);
                }
                controller.close();
              },
            }),
            { status: 200, headers: { 'content-type': 'application/x-ndjson' } },
          );
        },
      }),
    }),
  );

  await writeFile(descriptorPath, JSON.stringify(descriptor));
  const grant: ServiceGrant = {
    caller: 'reader',
    target: 'worker',
    service: descriptor.service,
    scope: { kind: 'service-read' },
  };
  const policy = ServicePolicySchema.parse({
    bindings: [
      {
        service: descriptor.service,
        descriptorPath,
        socketPath: ownerSocket,
        endpointPath: '/invoke',
        maxInflight: 4,
        limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5_000 },
        streamLimits: { responseBytes: 4 * 1024 * 1024, lifetimeMs: 120_000 },
      },
    ],
    grants: [grant],
  });
  const token = 'bulk-stream-test-token'.padEnd(40, 'x');
  const port = freePort();
  const broker = await startBroker(
    brokerConfig(
      { reader: token, worker: token },
      {
        port,
        serviceGrants: [grant],
        capabilities: { reader: [{ operation: 'stream', targets: ['worker'] }] },
      },
    ),
  );
  const brokers = [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }];
  const worker = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      brokers,
      services: policy,
      agentSocket: `${root}/worker.sock`,
    }),
  );
  const reader = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'reader',
      brokers,
      agentSocket: `${root}/reader.sock`,
    }),
  );
  const wire = createWireClient({ socketPath: `${root}/reader.sock` });
  const serviceFetch = createServiceFetch(wire, {
    to: 'worker',
    baseUrl: 'http://owner.invalid',
    descriptor,
  });

  try {
    await waitConnected(reader, worker);
    const response = await serviceFetch('http://owner.invalid/bulk/read', {
      method: 'POST',
      body: '{}',
    });
    expect(response.status).toBe(200);
    const received = await response.text();
    expect(Buffer.byteLength(received)).toBe(expectedBytes);
    expect(received.startsWith(line)).toBe(true);
    expect(received.endsWith(line)).toBe(true);

    // Negative control: operation-level responseBytes below payload still fails with invalid-response.
    const capped = await serviceFetch('http://owner.invalid/bulk/capped', {
      method: 'POST',
      body: '{}',
    });
    const cappedFailure = await capped.text().then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(cappedFailure).toBeInstanceOf(WireServiceError);
    expect(cappedFailure).toMatchObject({
      outcome: { status: 'failure', code: 'invalid-response', delivery: 'unknown' },
    });

    // Unary call on the same service binding continues to work under unary limits.
    const ping = await serviceFetch('http://owner.invalid/bulk/ping', {
      method: 'POST',
      body: '{}',
    });
    expect(ping.status).toBe(200);
    expect(await ping.json()).toEqual({ ok: true });
  } finally {
    wire.close();
    await reader.stop();
    await worker.stop();
    await broker.stop();
    owner.stop(true);
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);

test('createServiceIngress caps default bodyTimeoutMs at SERVICE_MAX_TIMEOUT_MS for 15-minute streams and rejects explicit values above it', async () => {
  const longStreamDescriptor = ServiceDescriptorSchema.parse({
    service: 'example.long-stream',
    revision: '1',
    maxInflight: 4,
    operations: [
      {
        id: 'follow',
        path: '/stream/follow',
        effect: 'read',
        limits: { requestBytes: 1024, responseBytes: 4 * 1024 * 1024, timeoutMs: 10_000 },
        response: { kind: 'stream', lifetimeMs: MAX_STREAM_TIMEOUT_MS },
      },
    ],
  });

  const ingress = createServiceIngress({
    descriptor: longStreamDescriptor,
    handler: () => new Response('ok\n', { status: 200 }),
  });

  const envelope = JSON.stringify({
    v: 1,
    id: crypto.randomUUID(),
    caller: 'reader',
    service: longStreamDescriptor.service,
    revision: longStreamDescriptor.revision,
    operation: 'follow',
    payload: '{}',
  });

  // Observe the exact delay armed for reading the POST envelope without waiting for the clock.
  const timer = spyOn(globalThis, 'setTimeout');
  try {
    const response = await ingress(
      new Request('http://owner.invalid/invoke', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: envelope,
      }),
    );
    expect(response.status).toBe(200);
    const delays = timer.mock.calls.map(([, delay]) => delay);
    expect(delays).toContain(SERVICE_MAX_TIMEOUT_MS);
    expect(delays).not.toContain(MAX_STREAM_TIMEOUT_MS);
  } finally {
    timer.mockRestore();
  }

  // Negative controls: explicit bodyTimeoutMs past SERVICE_MAX_TIMEOUT_MS is rejected at construction.
  for (const invalid of [SERVICE_MAX_TIMEOUT_MS + 1, MAX_STREAM_TIMEOUT_MS]) {
    expect(() =>
      createServiceIngress({
        descriptor: longStreamDescriptor,
        handler: () => new Response(),
        bodyTimeoutMs: invalid,
      }),
    ).toThrow(ZodError);
  }
  expect(() =>
    createServiceIngress({
      descriptor: longStreamDescriptor,
      handler: () => new Response(),
      bodyTimeoutMs: SERVICE_MAX_TIMEOUT_MS,
    }),
  ).not.toThrow();
});
