import { expect, test } from 'bun:test';
import { chmod, chown, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  type UnixClientRequestOptions,
  type UnixClientTransport,
  type UnixClientTransportConfig,
  UnixClientTransportError,
} from 'stitchkit/server';
import type { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import { MAX_TOPIC_NAME_BYTES } from '../packages/contracts/src/protocol/bounds.ts';
import { TopicNameSchema } from '../packages/contracts/src/protocol/event.ts';
import {
  ServiceIngressSchema,
  ServiceOutcomeSchema,
  type ServiceRoute,
} from '../packages/contracts/src/service/contracts.ts';
import {
  ServiceBindingSchema,
  ServiceDescriptorSchema,
  ServicePolicySchema,
} from '../packages/contracts/src/service/policy-schema.ts';
import { DOOR } from '../packages/local-client/src/door-paths.ts';
import { type Audit, createAudit } from '../packages/runtime/src/broker/audit.ts';
import { publicationTrace } from '../packages/runtime/src/node/publication-trace.ts';
import { PublicationTraceJournalEventSchema } from '../packages/runtime/src/node/publication-trace-schema.ts';
import { ServiceExecutor } from '../packages/runtime/src/service/executor.ts';
import { serviceTrace } from '../packages/runtime/src/service/trace.ts';
import { ServiceTraceJournalEventSchema } from '../packages/runtime/src/service/trace-schema.ts';
import { UnixTransportPool } from '../packages/runtime/src/service/transport-pool.ts';
import { fieldsOf } from './narrow.ts';

type RawSocketState = {
  buffer: Buffer;
};

type RawHttpRequest = {
  method: string;
  path: string;
  body: string;
};

type RawHttpResponse = {
  status: number;
  contentType: string;
  body: string;
  chunked?: boolean;
};

type KeepAliveServer = {
  readonly openCount: number;
  readonly closeCount: number;
  readonly requestCount: number;
  stop(): void;
};

/**
 * Minimal HTTP/1.1 keep-alive Unix socket server that counts raw accepted connections so tests can
 * directly prove Bun keep-alive socket reuse across sequential requests and streams.
 */
async function startKeepAliveUnixServer(
  socketPath: string,
  handle: (request: RawHttpRequest) => RawHttpResponse,
): Promise<KeepAliveServer> {
  let openCount = 0;
  let closeCount = 0;
  let requestCount = 0;
  const openSockets = new Set<Bun.Socket<RawSocketState>>();

  const server = Bun.listen<RawSocketState>({
    unix: socketPath,
    socket: {
      open(socket) {
        openCount += 1;
        socket.data = { buffer: Buffer.alloc(0) };
        openSockets.add(socket);
      },
      data(socket, chunk) {
        socket.data.buffer = Buffer.concat([socket.data.buffer, chunk]);
        while (true) {
          const headerEnd = socket.data.buffer.indexOf('\r\n\r\n');
          if (headerEnd === -1) return;
          const head = socket.data.buffer.subarray(0, headerEnd).toString('latin1');
          const [requestLine = '', ...headerLines] = head.split('\r\n');
          const [method = 'GET', path = '/'] = requestLine.split(' ');
          let contentLength = 0;
          for (const line of headerLines) {
            const sep = line.indexOf(':');
            if (sep === -1) continue;
            if (line.slice(0, sep).trim().toLowerCase() === 'content-length') {
              contentLength = Number.parseInt(line.slice(sep + 1).trim(), 10) || 0;
            }
          }
          const bodyStart = headerEnd + 4;
          if (socket.data.buffer.byteLength < bodyStart + contentLength) return;
          const body = socket.data.buffer
            .subarray(bodyStart, bodyStart + contentLength)
            .toString('utf8');
          socket.data.buffer = socket.data.buffer.subarray(bodyStart + contentLength);
          requestCount += 1;
          const reply = handle({ method, path, body });
          const payload = Buffer.from(reply.body, 'utf8');
          if (reply.chunked) {
            const headWire =
              `HTTP/1.1 ${reply.status} OK\r\n` +
              `Content-Type: ${reply.contentType}\r\n` +
              'Transfer-Encoding: chunked\r\n' +
              'Connection: keep-alive\r\n\r\n';
            const bodyWire =
              payload.byteLength === 0
                ? Buffer.from('0\r\n\r\n', 'latin1')
                : Buffer.concat([
                    Buffer.from(`${payload.byteLength.toString(16)}\r\n`, 'latin1'),
                    payload,
                    Buffer.from('\r\n0\r\n\r\n', 'latin1'),
                  ]);
            socket.write(Buffer.concat([Buffer.from(headWire, 'latin1'), bodyWire]));
          } else {
            const wire =
              `HTTP/1.1 ${reply.status} OK\r\n` +
              `Content-Type: ${reply.contentType}\r\n` +
              `Content-Length: ${payload.byteLength}\r\n` +
              'Connection: keep-alive\r\n\r\n';
            socket.write(Buffer.concat([Buffer.from(wire, 'latin1'), payload]));
          }
        }
      },
      close(socket) {
        closeCount += 1;
        openSockets.delete(socket);
      },
      error(socket) {
        openSockets.delete(socket);
      },
    },
  });
  await chmod(socketPath, 0o600);

  return {
    get openCount() {
      return openCount;
    },
    get closeCount() {
      return closeCount;
    },
    get requestCount() {
      return requestCount;
    },
    stop() {
      for (const socket of openSockets) socket.terminate();
      openSockets.clear();
      server.stop(true);
    },
  };
}

class CountingExecutor extends ServiceExecutor {
  readonly transports: UnixClientTransport[] = [];
  readonly configs: UnixClientTransportConfig[] = [];

  protected override createTransport(
    config: UnixClientTransportConfig,
  ): UnixClientTransport {
    this.configs.push(config);
    const transport = super.createTransport(config);
    this.transports.push(transport);
    return transport;
  }
}

/**
 * Non-mutating Proxy that counts `safeParse` calls on a Zod v4 schema without touching lazy
 * prototype accessors (which `spyOn` refuses before first read) while preserving `_zod` traits.
 */
function countSafeParses<Schema extends z.ZodType>(
  schema: Schema,
): { schema: Schema; readonly calls: number } {
  let calls = 0;
  const proxy = new Proxy(schema, {
    get(target, prop) {
      if (prop === 'safeParse') {
        return (data: unknown, params?: Parameters<z.ZodType['safeParse']>[1]) => {
          calls += 1;
          return target.safeParse(data, params);
        };
      }
      return Reflect.get(target, prop, target);
    },
  });
  return {
    schema: proxy,
    get calls() {
      return calls;
    },
  };
}

test('ServiceExecutor shares one keep-alive Unix pool across unary/stream operations with distinct limits via withOptions', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-keepalive-exec-'));
  let server: KeepAliveServer | undefined;
  let executor: CountingExecutor | undefined;
  try {
    const socketPath = join(root, 'owner.sock');
    const descriptorPath = join(root, 'descriptor.json');
    const descriptor = ServiceDescriptorSchema.parse({
      service: 'example.pooled',
      revision: '1',
      maxInflight: 16,
      operations: [
        {
          id: 'small',
          path: '/pooled/small',
          effect: 'read',
          limits: { requestBytes: 128, responseBytes: 64, timeoutMs: 2_000 },
          response: { kind: 'unary' },
        },
        {
          id: 'large',
          path: '/pooled/large',
          effect: 'read',
          limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 4_000 },
          response: { kind: 'unary' },
        },
        {
          id: 'stream',
          path: '/pooled/stream',
          effect: 'read',
          limits: { requestBytes: 256, responseBytes: 65536, timeoutMs: 3_000 },
          response: { kind: 'stream', lifetimeMs: 30_000 },
        },
      ],
    });
    await writeFile(descriptorPath, JSON.stringify(descriptor));

    server = await startKeepAliveUnixServer(socketPath, (request) => {
      const ingress = ServiceIngressSchema.parse(JSON.parse(request.body));
      const parsed = fieldsOf(JSON.parse(ingress.payload));
      if (ingress.operation === 'stream') {
        return {
          status: 200,
          contentType: 'application/x-ndjson',
          body: '{"seq":1}\n{"seq":2}\n',
          chunked: true,
        };
      }
      if (ingress.operation === 'large') {
        return {
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify({ data: 'x'.repeat(1024) }),
        };
      }
      return {
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ data: parsed.oversized ? 'y'.repeat(200) : 'ok' }),
      };
    });

    const policy = ServicePolicySchema.parse({
      bindings: [
        ServiceBindingSchema.parse({
          service: descriptor.service,
          descriptorPath,
          socketPath,
          endpointPath: '/invoke',
          maxInflight: 16,
          limits: { requestBytes: 2048, responseBytes: 8192, timeoutMs: 5_000 },
        }),
      ],
      grants: [
        {
          caller: 'reader',
          target: 'worker',
          service: descriptor.service,
          scope: { kind: 'service-read' },
        },
      ],
    });
    executor = new CountingExecutor(policy, 'worker');
    const route = (
      operation: 'small' | 'large' | 'stream',
      payload = '{}',
    ): ServiceRoute => ({
      id: crypto.randomUUID(),
      from: 'reader',
      to: 'worker',
      service: descriptor.service,
      revision: '1',
      operation,
      payload,
      timeoutMs: 2_000,
    });

    // 10 small unary + 10 large unary + 5 chunked streams share ONE transport and ONE Unix socket.
    for (let i = 0; i < 10; i += 1) {
      const outcome = await executor.execute(
        route('small'),
        new AbortController().signal,
      );
      expect(outcome).toMatchObject({
        status: 'response',
        httpStatus: 200,
        payload: '{"data":"ok"}',
      });
    }
    for (let i = 0; i < 10; i += 1) {
      const outcome = await executor.execute(
        route('large'),
        new AbortController().signal,
      );
      expect(outcome.status).toBe('response');
    }
    for (let i = 0; i < 5; i += 1) {
      const opened = await executor.openStream(
        route('stream'),
        new AbortController().signal,
      );
      if (!opened.accepted) throw new Error('expected stream accepted');
      expect(await opened.response.text()).toBe('{"seq":1}\n{"seq":2}\n');
      await opened.close();
    }

    expect(executor.transports).toHaveLength(1);
    expect(executor.configs[0]?.rejectWorldAccessible).toBe(true);
    expect(server.requestCount).toBe(25);
    expect(server.openCount).toBe(1);

    // Per-operation `withOptions({ maxResponseBytes: 64 })` still refuses an oversized `small` reply
    // without blocking subsequent `large` replies on the same pooled transport.
    const oversized = await executor.execute(
      route('small', JSON.stringify({ oversized: true })),
      new AbortController().signal,
    );
    expect(oversized).toMatchObject({ status: 'failure', code: 'invalid-response' });
    const afterOversized = await executor.execute(
      route('large'),
      new AbortController().signal,
    );
    expect(afterOversized.status).toBe('response');
    expect(executor.transports).toHaveLength(1);
    // Only the aborted oversized connection was replaced; no extra connections were opened.
    expect(server.openCount).toBe(2);

    await executor.drain();
    expect(executor.transports[0]?.closed).toBe(true);
  } finally {
    await executor?.drain();
    server?.stop();
    await rm(root, { recursive: true, force: true });
  }
});

test('ClientSession reuses one Bun HTTP/1.1 keep-alive Unix connection across sequential WireClient calls', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-keepalive-client-'));
  let server: KeepAliveServer | undefined;
  let client: ReturnType<typeof createWireClient> | undefined;
  try {
    const socketPath = join(root, 'agent.sock');
    const seenPaths: string[] = [];
    server = await startKeepAliveUnixServer(socketPath, (request) => {
      seenPaths.push(`${request.method} ${request.path}`);
      return {
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          v: LOCAL_API_VERSION,
          outcome: {
            status: 'response',
            delivery: 'received',
            httpStatus: 200,
            payload: '{"ok":true}',
          },
        }),
      };
    });

    client = createWireClient({ socketPath });
    for (let i = 0; i < 25; i += 1) {
      const result = await client.invokeService({
        to: 'worker',
        service: 'example.pooled',
        revision: '1',
        operation: 'small',
        payload: '{}',
        timeoutMs: 2_000,
      });
      expect(result.outcome).toMatchObject({
        status: 'response',
        httpStatus: 200,
        payload: '{"ok":true}',
      });
    }
    expect(server.requestCount).toBe(25);
    expect(server.openCount).toBe(1);
    expect(seenPaths.every((entry) => entry === `POST ${DOOR.invokeService}`)).toBe(true);
  } finally {
    client?.close();
    server?.stop();
    await rm(root, { recursive: true, force: true });
  }
});

test('ServiceExecutor maps UNIX_TARGET_REFUSED to denied/policy with force-close, keeps UNIX_CONNECT_FAILED non-disruptive, and links openStream to drain', async () => {
  const root = await mkdtemp(join(tmpdir(), 'ws-'));
  let server: KeepAliveServer | undefined;
  let targetExecutor: CountingExecutor | undefined;
  let connectExecutor: ServiceExecutor | undefined;
  let drainExecutor: CountingExecutor | undefined;
  try {
    // 1. Group-writable parent dir (0o770, same uid/gid) passes `isPrivateUnixEndpoint` but is
    //    deterministically refused by StitchKit `assertUnixSocketClientTarget` (`UNIX_TARGET_REFUSED`).
    //    Executor must map it to `code: 'denied'`, `delivery: 'not-dispatched'`, `refusal: 'policy'`
    //    and force-close the pooled transport.
    const groupWritableDir = join(root, 'gw');
    await mkdir(groupWritableDir);
    // On macOS, temp dirs under `/tmp` inherit `wheel` (gid 0); align gid with the process so
    // `isPrivateUnixEndpoint` passes as intended and StitchKit's `assertUnixSocketClientTarget` fires.
    const uid = process.getuid?.();
    const gid = process.getgid?.();
    if (uid !== undefined && gid !== undefined) await chown(groupWritableDir, uid, gid);
    await chmod(groupWritableDir, 0o770);
    const socketPath = join(groupWritableDir, 'o.sock');
    const descriptorPath = join(root, 'descriptor.json');
    const descriptor = ServiceDescriptorSchema.parse({
      service: 'example.refusal',
      revision: '1',
      maxInflight: 8,
      operations: [
        {
          id: 'read',
          path: '/refusal/read',
          effect: 'read',
          limits: { requestBytes: 1024, responseBytes: 1024, timeoutMs: 2_000 },
          response: { kind: 'unary' },
        },
        {
          id: 'stream',
          path: '/refusal/stream',
          effect: 'read',
          limits: { requestBytes: 1024, responseBytes: 65536, timeoutMs: 2_000 },
          response: { kind: 'stream', lifetimeMs: 30_000 },
        },
      ],
    });
    await writeFile(descriptorPath, JSON.stringify(descriptor));

    server = await startKeepAliveUnixServer(socketPath, () => ({
      status: 200,
      contentType: 'application/json',
      body: '{"ok":true}',
    }));
    const policy = ServicePolicySchema.parse({
      bindings: [
        ServiceBindingSchema.parse({
          service: descriptor.service,
          descriptorPath,
          socketPath,
          endpointPath: '/invoke',
          maxInflight: 8,
          limits: { requestBytes: 2048, responseBytes: 4096, timeoutMs: 5_000 },
        }),
      ],
      grants: [
        {
          caller: 'reader',
          target: 'worker',
          service: descriptor.service,
          scope: { kind: 'service-read' },
        },
      ],
    });
    const route = (operation: 'read' | 'stream' = 'read'): ServiceRoute => ({
      id: crypto.randomUUID(),
      from: 'reader',
      to: 'worker',
      service: descriptor.service,
      revision: '1',
      operation,
      payload: '{}',
      timeoutMs: 2_000,
    });

    targetExecutor = new CountingExecutor(policy, 'worker');
    const refused = await targetExecutor.execute(
      route('read'),
      new AbortController().signal,
    );
    expect(refused).toMatchObject({
      status: 'failure',
      code: 'denied',
      delivery: 'not-dispatched',
      refusal: 'policy',
    });
    expect(targetExecutor.transports).toHaveLength(1);
    expect(targetExecutor.transports[0]?.closed).toBe(true);
    expect(server.requestCount).toBe(0);

    // 2. `UNIX_CONNECT_FAILED` retires the transport non-disruptively: a parallel in-flight call on
    //    the same pooled transport completes cleanly, the retired transport closes once drained, and
    //    the failed call settles as `unavailable` / `not-dispatched`.
    await chmod(groupWritableDir, 0o700);
    const heldStarted = Promise.withResolvers<void>();
    const heldRelease = Promise.withResolvers<void>();
    let injectedCalls = 0;
    let fakeClosed = false;
    class ConnectFailureExecutor extends ServiceExecutor {
      protected override createTransport(
        config: UnixClientTransportConfig,
      ): UnixClientTransport {
        const transport: UnixClientTransport = {
          fetch: async () => new Response('{"unused":true}', { status: 200 }),
          withOptions: () => async () => {
            injectedCalls += 1;
            if (injectedCalls === 1) {
              heldStarted.resolve();
              await heldRelease.promise;
              return new Response('{"held":true}', {
                status: 200,
                headers: { 'content-type': 'application/json' },
              });
            }
            throw new UnixClientTransportError(
              'UNIX_CONNECT_FAILED',
              'simulated transient connect failure',
              'not-dispatched',
              { socketPath: config.socketPath },
            );
          },
          get closed() {
            return fakeClosed;
          },
          async close() {
            fakeClosed = true;
          },
        };
        return transport;
      }
    }
    connectExecutor = new ConnectFailureExecutor(policy, 'worker');
    const first = connectExecutor.execute(route('read'), new AbortController().signal);
    await heldStarted.promise;
    const failed = await connectExecutor.execute(
      route('read'),
      new AbortController().signal,
    );
    expect(failed).toMatchObject({
      status: 'failure',
      code: 'unavailable',
      delivery: 'not-dispatched',
      refusal: 'none',
    });
    // Parallel in-flight call must keep the retired transport alive until it finishes.
    expect(fakeClosed).toBe(false);
    heldRelease.resolve();
    expect(await first).toMatchObject({
      status: 'response',
      httpStatus: 200,
      payload: '{"held":true}',
    });
    expect(fakeClosed).toBe(true);

    // 3. `openStream()` is linked to `executor.drain()`: draining cancels post-drain stream opens
    //    without resurrecting or leaking a pooled transport.
    drainExecutor = new CountingExecutor(policy, 'worker');
    await drainExecutor.drain();
    const afterDrain = await drainExecutor.openStream(
      route('stream'),
      new AbortController().signal,
    );
    expect(afterDrain).toMatchObject({
      accepted: false,
      outcome: { status: 'failure', code: 'cancelled', delivery: 'not-dispatched' },
    });
    expect(drainExecutor.transports).toHaveLength(0);
  } finally {
    await targetExecutor?.drain();
    await connectExecutor?.drain();
    await drainExecutor?.drain();
    server?.stop();
    await rm(root, { recursive: true, force: true });
  }
});

test('UnixTransportPool severs retired draining entries on force-close, recovers closed transports, caps fetch cache at 64, and refuses post-closeAll acquire', async () => {
  type FakeTransport = UnixClientTransport & {
    markClosed(): void;
    readonly withOptionsCalls: UnixClientRequestOptions[];
  };
  const created: FakeTransport[] = [];
  const pool = new UnixTransportPool(() => {
    let closed = false;
    const withOptionsCalls: UnixClientRequestOptions[] = [];
    const transport: FakeTransport = {
      withOptionsCalls,
      fetch: async () => new Response('ok', { status: 200 }),
      withOptions(options) {
        withOptionsCalls.push(options);
        return async () => new Response(JSON.stringify(options), { status: 200 });
      },
      get closed() {
        return closed;
      },
      markClosed() {
        closed = true;
      },
      async close() {
        closed = true;
      },
    };
    created.push(transport);
    return transport;
  });

  const baseLimits = {
    responseKind: 'unary' as const,
    maxRequestBytes: 1024,
    maxResponseBytes: 4096,
    headersTimeoutMs: 5_000,
  };

  // 1. Non-disruptive retire puts active transport into `retired`; a subsequent security force-close
  //    must sever that already-retired draining transport immediately.
  const first = pool.acquire('/tmp/a.sock', 0, baseLimits);
  expect(created).toHaveLength(1);
  pool.retireSocket('/tmp/a.sock', false);
  expect(created[0]?.closed).toBe(false);
  pool.retireSocket('/tmp/a.sock', true);
  expect(created[0]?.closed).toBe(true);
  first.release();

  // 2. Closed-transport recovery: if an underlying transport closes externally, the next acquire
  //    opens a fresh replacement transport instead of returning the dead instance.
  const second = pool.acquire('/tmp/a.sock', 1, baseLimits);
  expect(created).toHaveLength(2);
  second.release();
  created[1]?.markClosed();
  const recovered = pool.acquire('/tmp/a.sock', 1, baseLimits);
  expect(created).toHaveLength(3);
  recovered.release();

  // 3. `MAX_CACHED_FETCH_VARIANTS` (64) caches the first 64 distinct limit tuples and still invokes
  //    `withOptions` accurately for tuples beyond 64 without unbounded cache growth.
  const active = created[2];
  if (active === undefined) throw new Error('expected recovered transport');
  for (let i = 0; i < 70; i += 1) {
    const slot = pool.acquire('/tmp/a.sock', 1, {
      responseKind: 'unary',
      maxRequestBytes: 1024 + i,
      maxResponseBytes: 4096 + i,
      headersTimeoutMs: 5_000,
    });
    const reply = await slot.fetch('http://owner.invalid/check');
    const seen = fieldsOf(await reply.json());
    expect(seen.maxRequestBytes).toBe(1024 + i);
    slot.release();
  }
  const callsAfterFirstSweep = active.withOptionsCalls.length;
  // Re-acquiring tuple #0 hits the 64-entry cache (0 new withOptions calls).
  const cachedHit = pool.acquire('/tmp/a.sock', 1, {
    responseKind: 'unary',
    maxRequestBytes: 1024,
    maxResponseBytes: 4096,
    headersTimeoutMs: 5_000,
  });
  cachedHit.release();
  expect(active.withOptionsCalls.length).toBe(callsAfterFirstSweep);
  // Re-acquiring tuple #69 was not cached past the 64 cap (1 new withOptions call).
  const uncachedMiss = pool.acquire('/tmp/a.sock', 1, {
    responseKind: 'unary',
    maxRequestBytes: 1024 + 69,
    maxResponseBytes: 4096 + 69,
    headersTimeoutMs: 5_000,
  });
  uncachedMiss.release();
  expect(active.withOptionsCalls.length).toBe(callsAfterFirstSweep + 1);

  // 4. `closeAll()` closes every transport and refuses any post-shutdown `acquire()`.
  await pool.closeAll();
  expect(active.closed).toBe(true);
  expect(() => pool.acquire('/tmp/a.sock', 1, baseLimits)).toThrow(
    'UnixTransportPool is closed',
  );
});

test('agent trace journals hit StitchKit single-pass safeParse fast-path for batched and single records and fail closed', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-journal-fastpath-'));
  let serviceAudit: Audit | undefined;
  let pubAudit: Audit | undefined;
  let nonIdempotentAudit: Audit | undefined;
  try {
    const servicePath = join(root, 'service.jsonl');
    const pubPath = join(root, 'pub.jsonl');
    const nonIdempotentPath = join(root, 'non-idempotent.jsonl');

    const serviceCounter = countSafeParses(ServiceTraceJournalEventSchema);
    const pubCounter = countSafeParses(PublicationTraceJournalEventSchema);
    const nonIdempotentCounter = countSafeParses(
      ServiceTraceJournalEventSchema.superRefine(() => {}),
    );

    serviceAudit = await createAudit(
      servicePath,
      2048,
      { maxBytes: 8 * 1024 * 1024, keep: 2 },
      serviceCounter.schema,
    );
    pubAudit = await createAudit(
      pubPath,
      2048,
      { maxBytes: 8 * 1024 * 1024, keep: 2 },
      pubCounter.schema,
    );
    nonIdempotentAudit = await createAudit(
      nonIdempotentPath,
      2048,
      { maxBytes: 8 * 1024 * 1024, keep: 2 },
      nonIdempotentCounter.schema,
    );

    // Batched path via `serviceTrace` (5 complete traces -> 5 `service-phase-batch` frames)
    // plus 5 direct single `service-phase` submits = 10 journal frames -> exactly 10 safeParse calls.
    const sTrace = serviceTrace(serviceAudit, 'reader', { summarize: false });
    const okOutcome = ServiceOutcomeSchema.parse({
      status: 'response',
      delivery: 'received',
      httpStatus: 200,
      payload: '{}',
    });
    for (let i = 0; i < 5; i += 1) {
      const traceId = crypto.randomUUID();
      sTrace({ traceId }, 'door-entry', 0);
      sTrace(
        { traceId, to: 'worker', service: 'example.pooled', operation: 'small' },
        'door-parsed',
        1,
      );
      sTrace({ traceId }, 'door-terminal', 2, okOutcome);
      serviceAudit.write({
        kind: 'service-phase',
        node: 'reader',
        traceId,
        phase: 'door-entry',
        elapsedMs: i,
      });
    }

    // Batched path via `publicationTrace` (including a RealtimeRequestPhaseSchema phase `'engine-handoff'`)
    // plus 5 direct single `publication-phase` submits = 10 journal frames -> exactly 10 safeParse calls.
    const pTrace = publicationTrace(pubAudit, 'worker', { summarize: false });
    const bootId = crypto.randomUUID();
    for (let i = 0; i < 5; i += 1) {
      const tuple = { topic: 'generic.burst', bootId, seq: i };
      pTrace(tuple, 'door-received', { elapsedMs: 0 });
      pTrace(tuple, 'engine-handoff', { lane: 'primary', elapsedMs: 1 });
      pTrace(tuple, 'door-response-ready', {
        elapsedMs: 2,
        outcome: 'accepted',
        callerAborted: false,
      });
      pubAudit.write({
        kind: 'publication-phase',
        producer: 'worker',
        topic: 'generic.burst',
        bootId,
        seq: 100 + i,
        phase: 'door-received',
        lane: null,
        elapsedMs: i,
        outcome: 'pending',
        callerAborted: false,
      });
    }

    // Negative control for the counter itself: a schema with `.superRefine` must trigger 2x safeParse.
    const controlTraceId = crypto.randomUUID();
    for (let i = 0; i < 5; i += 1) {
      nonIdempotentAudit.write({
        kind: 'service-phase',
        node: 'reader',
        traceId: controlTraceId,
        phase: 'door-entry',
        elapsedMs: i,
      });
    }

    await serviceAudit.flush();
    await pubAudit.flush();
    await nonIdempotentAudit.flush();

    expect(serviceAudit.status().dropped).toBe(0);
    expect(pubAudit.status().dropped).toBe(0);
    expect(nonIdempotentAudit.status().dropped).toBe(0);
    expect(serviceCounter.calls).toBe(10);
    expect(pubCounter.calls).toBe(10);
    expect(nonIdempotentCounter.calls).toBe(10);

    // Negative control: off-schema event kinds are still refused fail-closed on narrowed agent journals.
    serviceAudit.write({
      kind: 'disconnect',
      nodeId: 'reader',
      broker: 'primary',
      reason: 'test',
    });
    pubAudit.write({
      kind: 'disconnect',
      nodeId: 'worker',
      broker: 'primary',
      reason: 'test',
    });
    await serviceAudit.flush();
    await pubAudit.flush();
    expect(serviceAudit.status().dropped).toBe(1);
    expect(pubAudit.status().dropped).toBe(1);

    // TopicNameSchema keeps exact MAX_TOPIC_NAME_BYTES enforcement without a `.superRefine`.
    expect(TopicNameSchema.safeParse('').success).toBe(false);
    expect(TopicNameSchema.safeParse('a\n').success).toBe(false);
    expect(TopicNameSchema.safeParse('a'.repeat(MAX_TOPIC_NAME_BYTES)).success).toBe(
      true,
    );
    expect(TopicNameSchema.safeParse('a'.repeat(MAX_TOPIC_NAME_BYTES + 1)).success).toBe(
      false,
    );
    expect(TopicNameSchema.safeParse('topic.é').success).toBe(false);
  } finally {
    await serviceAudit?.close();
    await pubAudit?.close();
    await nonIdempotentAudit?.close();
    await rm(root, { recursive: true, force: true });
  }
});
