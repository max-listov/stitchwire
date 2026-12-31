import { afterAll, describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import {
  classifyWireFailure,
  parseServiceDeclaration,
  SERVICE_MAX_RESPONSE_BYTES,
  type ServiceDescriptor,
  ServiceDescriptorSchema,
  serviceBindingLimitsFromDescriptor,
} from '../packages/local-client/src/contracts.ts';
import {
  createServiceCallQueue,
  createServiceFetch,
  createWireClient,
  createWireClientPool,
  writeServiceDeclarationFile,
} from '../packages/local-client/src/index.ts';
import { createServiceIngress } from '../packages/local-client/src/server.ts';
import { AuditRecordSchema } from '../packages/runtime/src/broker/audit-schema.ts';
import type { BrokerHandle } from '../packages/runtime/src/broker/contracts.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import {
  ServiceAuditBatcher,
  serviceAuditRecords,
} from '../packages/runtime/src/broker/service-audit.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import {
  ServiceAuditBatchSchema,
  type ServiceAuditRecord,
  ServiceAuditRecordSchema,
} from '../packages/runtime/src/service/audit-schema.ts';
import { brokerConfig, brokerLane, freePort, until } from './support.ts';

const root = mkdtempSync(join(tmpdir(), 'wire-service-helpers-'));
const TOKENS = {
  alpha: 'a'.repeat(40),
  bravo: 'b'.repeat(40),
};
const NAMESPACE = 'demo.';

afterAll(() => rm(root, { recursive: true, force: true }));

const JournalLineSchema = z.object({ event: AuditRecordSchema });
const StatePayloadSchema = z.object({
  hold: z.boolean().optional(),
  tag: z.string().optional(),
});

function readBrokerAuditEvents(path: string): z.output<typeof AuditRecordSchema>[] {
  return readFileSync(path, 'utf8')
    .trim()
    .split('\n')
    .filter(Boolean)
    .map((line) => JournalLineSchema.parse(JSON.parse(line)).event);
}

function expandServiceAudit(
  events: z.output<typeof AuditRecordSchema>[],
): ServiceAuditRecord[] {
  const out: ServiceAuditRecord[] = [];
  for (const event of events) {
    if (event.kind === 'service-batch') {
      const parsed = ServiceAuditBatchSchema.parse(event);
      out.push(...serviceAuditRecords(parsed));
    } else if (event.kind === 'service') {
      out.push(ServiceAuditRecordSchema.parse(event));
    }
  }
  return out;
}

describe('serviceBindingLimitsFromDescriptor', () => {
  test('computes unary-only, stream-only, and mixed unary+stream binding limits within schema bounds', () => {
    const unaryOnly = ServiceDescriptorSchema.parse({
      service: 'demo.unary',
      revision: '1',
      maxInflight: 6,
      operations: [
        {
          id: 'small.read',
          path: '/small',
          effect: 'read',
          limits: { requestBytes: 4096, responseBytes: 8192, timeoutMs: 2_000 },
          response: { kind: 'unary' },
        },
        {
          id: 'wide.read',
          path: '/wide',
          effect: 'read',
          limits: { requestBytes: 65_536, responseBytes: 262_144, timeoutMs: 12_000 },
          response: { kind: 'unary' },
        },
      ],
    });
    expect(serviceBindingLimitsFromDescriptor(unaryOnly)).toEqual({
      maxInflight: 6,
      limits: { requestBytes: 65_536, responseBytes: 262_144, timeoutMs: 12_000 },
    });

    const mixed = ServiceDescriptorSchema.parse({
      service: 'demo.mixed',
      revision: '1',
      maxInflight: 4,
      operations: [
        {
          id: 'state.read',
          path: '/state',
          effect: 'read',
          limits: { requestBytes: 8192, responseBytes: 65_536, timeoutMs: 5_000 },
          response: { kind: 'unary' },
        },
        {
          id: 'blob.stream',
          path: '/blob',
          effect: 'read',
          limits: {
            requestBytes: 16_384,
            responseBytes: 4 * 1024 * 1024,
            timeoutMs: 10_000,
          },
          response: { kind: 'stream', lifetimeMs: 180_000 },
        },
      ],
    });
    const mixedLimits = serviceBindingLimitsFromDescriptor(mixed);
    expect(mixedLimits).toEqual({
      maxInflight: 4,
      limits: { requestBytes: 16_384, responseBytes: 65_536, timeoutMs: 10_000 },
      streamLimits: { responseBytes: 4 * 1024 * 1024, lifetimeMs: 180_000 },
    });
    expect(
      parseServiceDeclaration({
        binding: {
          service: mixed.service,
          descriptorPath: '/tmp/mixed.descriptor.json',
          socketPath: '/tmp/mixed.sock',
          endpointPath: '/invoke',
          ...mixedLimits,
        },
        callers: [{ caller: 'alpha', scope: { kind: 'service-read' } }],
      }).ok,
    ).toBe(true);

    const streamOnly = ServiceDescriptorSchema.parse({
      service: 'demo.stream',
      revision: '1',
      maxInflight: 2,
      operations: [
        {
          id: 'feed.watch',
          path: '/feed',
          effect: 'read',
          limits: {
            requestBytes: 4096,
            responseBytes: 8 * 1024 * 1024,
            timeoutMs: 5_000,
          },
          response: { kind: 'stream', lifetimeMs: 600_000 },
        },
      ],
    });
    const streamOnlyLimits = serviceBindingLimitsFromDescriptor(streamOnly);
    expect(streamOnlyLimits).toEqual({
      maxInflight: 2,
      limits: {
        requestBytes: 4096,
        responseBytes: SERVICE_MAX_RESPONSE_BYTES,
        timeoutMs: 5_000,
      },
      streamLimits: { responseBytes: 8 * 1024 * 1024, lifetimeMs: 600_000 },
    });
  });
});

describe('ServiceAuditBatcher callerProgram separation', () => {
  test('groups per callerProgram losslessly and omits callerProgram when absent', () => {
    const out: unknown[] = [];
    const batcher = new ServiceAuditBatcher((record) => out.push(record));
    const base = (
      ordinal: number,
      id: string,
      callerProgram?: string,
    ): ServiceAuditRecord => ({
      kind: 'service',
      ts: '2026-12-30T06:00:00.000Z',
      ordinal,
      id,
      from: 'alpha',
      to: 'bravo',
      service: 'demo.svc',
      operation: 'state.read',
      phase: 'result',
      outcome: 'received',
      ms: 2,
      requestBytes: 2,
      responseBytes: 12,
      delivery: 'delivered',
      transportCause: null,
      ...(callerProgram === undefined ? {} : { callerProgram }),
    });

    batcher.record(base(1, 'c1', 'prog-a'));
    batcher.record(base(2, 'c2', 'prog-a'));
    batcher.record(base(3, 'c3', 'prog-b'));
    batcher.record(base(4, 'c4', 'prog-b'));
    batcher.record(base(5, 'c5'));
    batcher.record(base(6, 'c6'));
    batcher.flush();

    expect(out).toHaveLength(3);
    const expanded = out.flatMap((entry) =>
      serviceAuditRecords(ServiceAuditBatchSchema.parse(entry)),
    );
    expect(expanded.map((row) => [row.id, row.callerProgram ?? null])).toEqual([
      ['c1', 'prog-a'],
      ['c2', 'prog-a'],
      ['c3', 'prog-b'],
      ['c4', 'prog-b'],
      ['c5', null],
      ['c6', null],
    ]);
  });
});

describe('createServiceCallQueue unit boundaries', () => {
  test('enforces global maxConcurrent, maxWaiting refusal, pre-aborted signal, and RangeError validation', async () => {
    expect(() => createServiceCallQueue({ maxConcurrent: 0 })).toThrow(RangeError);
    expect(() => createServiceCallQueue({ maxWaiting: -1 })).toThrow(RangeError);
    expect(() => createServiceCallQueue({ maxWaitMs: 0 })).toThrow(RangeError);

    const observations: {
      code?: string;
      delivery?: string;
      invocationMs: number | null;
    }[] = [];
    const queue = createServiceCallQueue({
      maxConcurrent: 1,
      maxWaiting: 1,
      onObserve: (obs) =>
        observations.push({
          code: obs.code,
          delivery: obs.delivery,
          invocationMs: obs.invocationMs,
        }),
    });

    const gate = Promise.withResolvers<void>();
    let dispatched = 0;
    const fakeInvoke = async (call: {
      to: string;
      service: string;
      operation: string;
      payload: string;
      timeoutMs: number;
      traceId?: string;
    }) => {
      dispatched += 1;
      if (dispatched === 1) await gate.promise;
      return {
        v: 7 as const,
        traceId: call.traceId ?? crypto.randomUUID(),
        outcome: {
          status: 'response' as const,
          delivery: 'received' as const,
          httpStatus: 200,
          payload: '{"ok":true}',
        },
      };
    };

    const baseCall = {
      to: 'bravo',
      service: 'demo.svc',
      operation: 'state.read',
      payload: '{}',
      timeoutMs: 5_000,
    };

    // Pre-aborted call never dispatches.
    const preAborted = new AbortController();
    preAborted.abort();
    const preRes = await queue.invoke(fakeInvoke, baseCall, {
      signal: preAborted.signal,
    });
    expect(preRes.outcome).toMatchObject({
      status: 'failure',
      code: 'cancelled',
      delivery: 'not-dispatched',
      cancellationOrigin: 'caller-abort',
    });
    expect(dispatched).toBe(0);

    // Call 1 takes the single global slot; Call 2 enters wait queue; Call 3 overflows maxWaiting=1.
    const p1 = queue.invoke(fakeInvoke, { ...baseCall, to: 'node-a' });
    const p2 = queue.invoke(fakeInvoke, { ...baseCall, to: 'node-b' });
    const p3 = await queue.invoke(fakeInvoke, { ...baseCall, to: 'node-c' });
    expect(p3.outcome).toMatchObject({
      status: 'failure',
      code: 'capacity',
      delivery: 'not-dispatched',
      refusal: 'capacity',
    });
    expect(queue.snapshot().globalActive).toBe(1);
    expect(queue.snapshot().globalWaiting).toBe(1);

    gate.resolve();
    const [r1, r2] = await Promise.all([p1, p2]);
    expect(r1.outcome.status).toBe('response');
    expect(r2.outcome.status).toBe('response');
    expect(dispatched).toBe(2);
    expect(queue.snapshot()).toEqual({ globalActive: 0, globalWaiting: 0, lanes: [] });
    expect(observations.filter((o) => o.invocationMs === null)).toHaveLength(2);
  });

  test('isolates throwing/rejecting onObserve and expires queued calls after maxWaitMs without dispatch', async () => {
    const syncThrowQueue = createServiceCallQueue({
      maxConcurrent: 2,
      onObserve() {
        throw new Error('metrics sink down');
      },
    });
    const asyncRejectQueue = createServiceCallQueue({
      maxConcurrent: 2,
      async onObserve() {
        throw new Error('async metrics down');
      },
    });
    const okInvoke = async (call: {
      to: string;
      service: string;
      operation: string;
      payload: string;
      timeoutMs: number;
      traceId?: string;
    }) => ({
      v: 7 as const,
      traceId: call.traceId ?? crypto.randomUUID(),
      outcome: {
        status: 'response' as const,
        delivery: 'received' as const,
        httpStatus: 200,
        payload: '{"kept":true}',
      },
    });
    const call = {
      to: 'bravo',
      service: 'demo.svc',
      operation: 'state.read',
      payload: '{}',
      timeoutMs: 5_000,
    };

    const rSync = await syncThrowQueue.invoke(okInvoke, call);
    expect(rSync.outcome).toMatchObject({ status: 'response', payload: '{"kept":true}' });
    const rAsync = await asyncRejectQueue.invoke(okInvoke, call);
    expect(rAsync.outcome).toMatchObject({
      status: 'response',
      payload: '{"kept":true}',
    });

    // maxWaitMs bounds queue waiting cleanly without dispatching the expired waiter.
    const timedQueue = createServiceCallQueue({ maxConcurrent: 1, maxWaitMs: 60 });
    const gate = Promise.withResolvers<void>();
    let dispatched = 0;
    const slowInvoke = async (input: typeof call & { traceId?: string }) => {
      dispatched += 1;
      if (dispatched === 1) await gate.promise;
      return okInvoke(input);
    };
    const p1 = timedQueue.invoke(slowInvoke, call);
    const expired = await timedQueue.invoke(slowInvoke, call);
    expect(expired.outcome).toMatchObject({
      status: 'failure',
      code: 'capacity',
      delivery: 'not-dispatched',
      refusal: 'capacity',
    });
    expect(expired.outcome.status === 'failure' ? expired.outcome.detail : '').toContain(
      'maxWaitMs',
    );
    expect(timedQueue.snapshot().globalWaiting).toBe(0);
    gate.resolve();
    expect((await p1).outcome.status).toBe('response');
    expect(dispatched).toBe(1);
  });
});

describe('Step 7 acceptance through a real broker and agents', () => {
  test('agent accepts SDK-derived mixed limits, queued call cancels without reaching node, pool reuses client, and broker audit names callerProgram', async () => {
    const dir = mkdtempSync(join(root, 'live-'));
    const port = await freePort();
    const brokerAuditPath = join(dir, 'broker-audit.jsonl');
    const broker: BrokerHandle = await startBroker(
      brokerConfig(TOKENS, {
        port,
        auditPath: brokerAuditPath,
        serviceNamespaces: { bravo: [NAMESPACE] },
      }),
    );

    const dropInDir = join(dir, 'bravo-services.d');
    mkdirSync(dropInDir, { recursive: true, mode: 0o700 });
    const descriptorPath = join(dir, 'demo.mixed.descriptor.json');
    const ownerSocket = join(dir, 'owner.sock');

    const mixedDescriptor: ServiceDescriptor = ServiceDescriptorSchema.parse({
      service: 'demo.mixed',
      revision: '1',
      maxInflight: 1,
      operations: [
        {
          id: 'state.read',
          path: '/state',
          effect: 'read',
          limits: { requestBytes: 4096, responseBytes: 65_536, timeoutMs: 5_000 },
          response: { kind: 'unary' },
        },
        {
          id: 'secret.write',
          path: '/secret',
          effect: 'write',
          limits: { requestBytes: 4096, responseBytes: 4096, timeoutMs: 5_000 },
          response: { kind: 'unary' },
        },
        {
          id: 'blob.stream',
          path: '/blob',
          effect: 'read',
          limits: {
            requestBytes: 4096,
            responseBytes: 2 * 1024 * 1024,
            timeoutMs: 10_000,
          },
          response: { kind: 'stream', lifetimeMs: 120_000 },
        },
      ],
    });
    writeFileSync(descriptorPath, JSON.stringify(mixedDescriptor, null, 2), {
      mode: 0o600,
    });

    // Acceptance 3: binding limits computed purely by `serviceBindingLimitsFromDescriptor`.
    const computedBinding = serviceBindingLimitsFromDescriptor(mixedDescriptor);
    const { path: declarationPath } = await writeServiceDeclarationFile(
      mixedDescriptor.service,
      {
        binding: {
          service: mixedDescriptor.service,
          descriptorPath,
          socketPath: ownerSocket,
          endpointPath: '/invoke',
          ...computedBinding,
        },
        callers: [{ caller: 'alpha', scope: { kind: 'service-read' } }],
      },
      { dropInDir },
    );

    const holdGate = Promise.withResolvers<void>();
    const holdEntered = Promise.withResolvers<void>();
    let unaryHits = 0;
    const STREAM_TOTAL_BYTES = 1_200_000; // > 1 MiB unary ceiling; proves streamLimits applied.

    const ingress = createServiceIngress({
      descriptor: mixedDescriptor,
      handler: async (request) => {
        const url = new URL(request.url);
        if (url.pathname === '/state') {
          unaryHits += 1;
          const body = StatePayloadSchema.parse(await request.json());
          if (body.hold) {
            holdEntered.resolve();
            await holdGate.promise;
          }
          return Response.json({ ok: true, tag: body.tag ?? 'default' });
        }
        if (url.pathname === '/blob') {
          const chunk = new Uint8Array(32_768).fill(0x61);
          let remaining = STREAM_TOTAL_BYTES;
          return new Response(
            new ReadableStream<Uint8Array>({
              pull(controller) {
                if (remaining <= 0) {
                  controller.close();
                  return;
                }
                const next = Math.min(remaining, chunk.byteLength);
                controller.enqueue(
                  next === chunk.byteLength ? chunk : chunk.subarray(0, next),
                );
                remaining -= next;
              },
            }),
            { status: 200, headers: { 'content-type': 'application/octet-stream' } },
          );
        }
        return Response.json({ ok: true });
      },
    });

    const ownerServer = bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
      Bun.serve({ unix, fetch: ingress }),
    );

    const alphaSocket = join(dir, 'alpha.sock');
    const bravoSocket = join(dir, 'bravo.sock');
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: alphaSocket,
        brokers: brokerLane(port, TOKENS.alpha),
      }),
    );
    const bravo = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'bravo',
        agentSocket: bravoSocket,
        brokers: brokerLane(port, TOKENS.bravo),
        services: {
          bindings: [],
          grants: [],
          namespaces: [NAMESPACE],
          descriptors: [declarationPath],
        },
      }),
    );

    const pool = createWireClientPool({ idleCloseMs: 60 });
    const call1Trace = crypto.randomUUID();
    const call2Trace = crypto.randomUUID();
    const call3Trace = crypto.randomUUID();
    const targetDeniedTrace = crypto.randomUUID();
    const brokerDeniedTrace = crypto.randomUUID();
    let brokerStopped = false;

    try {
      const bravoClient = createWireClient({ socketPath: bravoSocket });
      try {
        await until(async () => {
          const status = await bravoClient.status();
          return (
            status.connected &&
            status.services.declarations.descriptors.some(
              (entry) =>
                entry.service === 'demo.mixed' &&
                entry.state === 'loaded' &&
                status.services.declarations.refused.length === 0,
            ) &&
            status.services.declarations.lanes.some((lane) => lane.accepted === 1)
          );
        }, 12_000);
      } finally {
        bravoClient.close();
      }

      // Pool test: acquire reuses one client, then evicts after idleCloseMs; get() stays pinned.
      const lease1 = pool.acquire(alphaSocket);
      const lease2 = pool.acquire(alphaSocket);
      expect(lease1.client).toBe(lease2.client);
      expect(pool.stats()).toEqual({ activeSockets: 1, createdCount: 1, reusedCount: 1 });
      await until(async () => (await lease1.client.status()).connected, 10_000);
      lease1.release();
      lease1.release(); // idempotent
      lease2.release();
      await until(async () => pool.stats().activeSockets === 0, 5_000);

      const sharedClient = pool.get(alphaSocket);
      expect(pool.get(alphaSocket)).toBe(sharedClient);
      expect(pool.stats().activeSockets).toBe(1);

      // If a holder closes a pooled client directly, the pool evicts it and hands the next caller
      // a live client instead of the closed instance.
      const closedLease = pool.acquire(alphaSocket);
      closedLease.client.close();
      closedLease.release();
      const freshLease = pool.acquire(alphaSocket);
      expect(freshLease.client).not.toBe(closedLease.client);
      expect((await freshLease.client.status()).nodeId).toBe('alpha');
      freshLease.release();
      const liveSharedClient = pool.get(alphaSocket);

      // Acceptance 2: queue up to descriptor maxInflight=1; aborting waiting call never hits node.
      const queue = createServiceCallQueue({ descriptors: [mixedDescriptor] });
      const queuedClient = queue.wrap(liveSharedClient);

      const call1Promise = queuedClient.invokeService({
        traceId: call1Trace,
        to: 'bravo',
        service: 'demo.mixed',
        operation: 'state.read',
        payload: JSON.stringify({ hold: true, tag: 'first' }),
        timeoutMs: 5_000,
      });
      await holdEntered.promise;

      const call2Abort = new AbortController();
      const call2Promise = queuedClient.invokeService(
        {
          traceId: call2Trace,
          to: 'bravo',
          service: 'demo.mixed',
          operation: 'state.read',
          payload: JSON.stringify({ tag: 'cancelled-waiter' }),
          timeoutMs: 5_000,
        },
        { signal: call2Abort.signal },
      );

      await until(() => queue.snapshot().globalWaiting === 1, 5_000);
      call2Abort.abort();
      const call2Result = await call2Promise;
      expect(call2Result.outcome).toMatchObject({
        status: 'failure',
        code: 'cancelled',
        delivery: 'not-dispatched',
        cancellationOrigin: 'caller-abort',
      });
      expect(queue.snapshot().globalWaiting).toBe(0);

      // Also prove cancellation through `createServiceFetch` + `classifyWireFailure` consumer path.
      const queuedFetch = createServiceFetch(queuedClient, {
        to: 'bravo',
        baseUrl: 'http://service.local',
        descriptor: mixedDescriptor,
      });
      const fetchAbort = new AbortController();
      const fetchPromise = queuedFetch('http://service.local/state', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ tag: 'cancelled-fetch-waiter' }),
        signal: fetchAbort.signal,
      });
      await until(() => queue.snapshot().globalWaiting === 1, 5_000);
      fetchAbort.abort();
      let fetchError: unknown = null;
      try {
        await fetchPromise;
      } catch (error) {
        fetchError = error;
      }
      expect(classifyWireFailure(fetchError)).toMatchObject({
        permanence: 'cancelled',
        retry: 'do-not-retry',
        delivery: 'not-dispatched',
      });
      expect(queue.snapshot().globalWaiting).toBe(0);

      const call3Promise = queuedClient.invokeService({
        traceId: call3Trace,
        to: 'bravo',
        service: 'demo.mixed',
        operation: 'state.read',
        payload: JSON.stringify({ tag: 'third' }),
        timeoutMs: 5_000,
      });
      await until(() => queue.snapshot().globalWaiting === 1, 5_000);

      holdGate.resolve();
      const [call1Result, call3Result] = await Promise.all([call1Promise, call3Promise]);
      expect(call1Result.outcome.status).toBe('response');
      expect(call3Result.outcome.status).toBe('response');
      expect(unaryHits).toBe(2);

      // Acceptance 3 (streaming side): stream > 1 MiB succeeds under SDK-computed streamLimits.
      let receivedStreamBytes = 0;
      const stream = liveSharedClient.stream({
        to: 'bravo',
        source: {
          kind: 'service',
          service: 'demo.mixed',
          operation: 'blob.stream',
          payload: '{}',
        },
      });
      for await (const item of stream) {
        if (item.kind === 'chunk') receivedStreamBytes += item.data.byteLength;
        else if (item.kind === 'error') {
          throw new Error(`unexpected stream error: ${item.frame.detail}`);
        }
      }
      expect(receivedStreamBytes).toBe(STREAM_TOTAL_BYTES);

      // Trigger a target-level write denial (only service-read granted) AND a broker-level denial
      // (ungranted service rejected before dispatch).
      const targetDeniedResult = await liveSharedClient.invokeService({
        traceId: targetDeniedTrace,
        to: 'bravo',
        service: 'demo.mixed',
        operation: 'secret.write',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(targetDeniedResult.outcome).toMatchObject({
        status: 'failure',
        code: 'denied',
        delivery: 'not-dispatched',
      });

      const brokerDeniedResult = await liveSharedClient.invokeService({
        traceId: brokerDeniedTrace,
        to: 'bravo',
        service: 'demo.forbidden',
        operation: 'state.read',
        payload: '{}',
        timeoutMs: 5_000,
      });
      expect(brokerDeniedResult.outcome).toMatchObject({
        status: 'failure',
        code: 'denied',
        delivery: 'not-dispatched',
      });

      // Trigger a broker-level denied stream open as well.
      const deniedStream = liveSharedClient.stream({
        to: 'bravo',
        source: {
          kind: 'service',
          service: 'demo.forbidden',
          operation: 'blob.stream',
          payload: '{}',
        },
      });
      let sawDeniedStreamError = false;
      for await (const item of deniedStream) {
        if (item.kind === 'error' && item.frame.failure === 'denied') {
          sawDeniedStreamError = true;
        }
      }
      expect(sawDeniedStreamError).toBe(true);
    } finally {
      await pool.close();
      await alpha.stop();
      await bravo.stop();
      ownerServer.stop(true);
      await broker.stop();
      brokerStopped = true;
    }

    expect(brokerStopped).toBe(true);
    // Acceptance 1: broker audit journal names callerProgram on accepted calls, target-denied
    // calls, broker-denied calls, and stream-open, and NEVER saw the cancelled queued call.
    const rawAudit = readBrokerAuditEvents(brokerAuditPath);
    const serviceRows = expandServiceAudit(rawAudit);
    const expectedProgram = basename(process.execPath);

    const call1Rows = serviceRows.filter((row) => row.traceId === call1Trace);
    const call2Rows = serviceRows.filter((row) => row.traceId === call2Trace);
    const call3Rows = serviceRows.filter((row) => row.traceId === call3Trace);
    const targetDeniedRows = serviceRows.filter(
      (row) => row.traceId === targetDeniedTrace,
    );
    const brokerDeniedRows = serviceRows.filter(
      (row) => row.traceId === brokerDeniedTrace,
    );
    const streamOpenRows = rawAudit.filter(
      (
        row,
      ): row is Extract<z.output<typeof AuditRecordSchema>, { kind: 'stream-open' }> =>
        row.kind === 'stream-open' &&
        (row.subject === 'demo.mixed:blob.stream' ||
          row.subject === 'demo.forbidden:blob.stream'),
    );

    expect(call1Rows.length).toBeGreaterThanOrEqual(2);
    expect(call3Rows.length).toBeGreaterThanOrEqual(2);
    expect(call2Rows).toHaveLength(0);
    expect(targetDeniedRows).toHaveLength(2);
    expect(brokerDeniedRows).toHaveLength(1);
    expect(brokerDeniedRows[0]?.outcome).toBe('denied');
    expect(streamOpenRows).toHaveLength(2);
    expect(streamOpenRows.map((row) => [row.subject, row.accepted])).toEqual([
      ['demo.mixed:blob.stream', true],
      ['demo.forbidden:blob.stream', false],
    ]);

    for (const row of [
      ...call1Rows,
      ...call3Rows,
      ...targetDeniedRows,
      ...brokerDeniedRows,
      ...streamOpenRows,
    ]) {
      expect(row.callerProgram).toBe(expectedProgram);
    }
  });
});
