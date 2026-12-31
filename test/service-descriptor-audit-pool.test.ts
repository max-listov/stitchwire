import { expect, spyOn, test } from 'bun:test';
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  stat,
  unlink,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import type { UnixClientTransport, UnixClientTransportConfig } from 'stitchkit/server';
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import {
  ServiceOutcomeSchema,
  type ServiceRoute,
  serviceFailure,
} from '../packages/contracts/src/service/contracts.ts';
import {
  ServiceBindingSchema,
  ServiceDescriptorSchema,
  type ServiceGrant,
  ServicePolicySchema,
} from '../packages/contracts/src/service/policy-schema.ts';
import { createAudit } from '../packages/runtime/src/broker/audit.ts';
import type { AuditEvent } from '../packages/runtime/src/broker/audit-schema.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { publicationTrace } from '../packages/runtime/src/node/publication-trace.ts';
import {
  PublicationPhaseBatchSchema,
  publicationTraceCounts,
  publicationTraceRecords,
} from '../packages/runtime/src/node/publication-trace-schema.ts';
import { ServiceDescriptorStore } from '../packages/runtime/src/service/descriptor-store.ts';
import { ServiceExecutor } from '../packages/runtime/src/service/executor.ts';
import { serviceTrace } from '../packages/runtime/src/service/trace.ts';
import {
  ServicePhaseBatchSchema,
  serviceTraceCounts,
  serviceTraceRecords,
} from '../packages/runtime/src/service/trace-schema.ts';
import { readJournalFiles } from './journal-files.ts';
import { fieldsOf } from './narrow.ts';
import { brokerConfig, freePort, until, waitConnected } from './support.ts';

const ModeSchema = z.looseObject({ mode: z.string().optional() });

class CountingDescriptorStore extends ServiceDescriptorStore {
  reads = 0;

  protected override readFile(path: string, signal?: AbortSignal): Promise<Uint8Array> {
    this.reads += 1;
    return super.readFile(path, signal);
  }
}

class ObservedServiceExecutor extends ServiceExecutor {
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

function makeDescriptor(revision: string, timeoutMs = 1000, service = 'example.cache') {
  return ServiceDescriptorSchema.parse({
    service,
    revision,
    maxInflight: 16,
    operations: [
      {
        id: 'read',
        path: '/cache/read',
        effect: 'read',
        limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs },
        response: { kind: 'unary' },
      },
      {
        id: 'stream',
        path: '/cache/stream',
        effect: 'read',
        limits: { requestBytes: 1024, responseBytes: 65536, timeoutMs },
        response: { kind: 'stream', lifetimeMs: 30_000 },
      },
    ],
  });
}

/** Read active and rotated journal generations oldest-to-newest so rotation tests verify zero loss. */
async function readAllJournalEvents(
  dir: string,
  fileName: string,
): Promise<Array<Record<string, unknown>>> {
  const events: Array<Record<string, unknown>> = [];
  for (const { content } of await readJournalFiles(join(dir, fileName))) {
    for (const line of content.toString('utf8').split('\n')) {
      if (line.trim() === '') continue;
      events.push(fieldsOf(JSON.parse(line).event));
    }
  }
  return events;
}

function makeBinding(
  descriptorPath: string,
  socketPath: string,
  service = 'example.cache',
) {
  return ServiceBindingSchema.parse({
    service,
    descriptorPath,
    socketPath,
    endpointPath: '/invoke',
    maxInflight: 16,
    limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5_000 },
  });
}

test('ServiceDescriptorStore caches valid descriptors fail-closed across racy-stat, in-place rewrite, errors, and capacity', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-descriptor-cache-'));
  const path = join(root, 'descriptor.json');
  const socketPath = join(root, 'owner.sock');
  let clockMs = Date.now();
  const store = new CountingDescriptorStore(() => clockMs);
  const binding = makeBinding(path, socketPath);

  try {
    const bodyV1 = JSON.stringify(makeDescriptor('1', 1000));
    const bodyV2SameSize = JSON.stringify(makeDescriptor('2', 2000));
    expect(Buffer.byteLength(bodyV1)).toBe(Buffer.byteLength(bodyV2SameSize));
    await writeFile(path, bodyV1);
    const initialStat = await stat(path);

    const parseSpy = spyOn(JSON, 'parse');
    try {
      // Cache miss: reads once and parses once.
      const first = await store.load(binding);
      expect(first.state).toBe('loaded');
      if (first.state !== 'loaded') throw new Error('expected loaded descriptor');
      expect(store.reads).toBe(1);
      expect(parseSpy).toHaveBeenCalledTimes(1);

      // Within the 3 s racy-stat window: re-reads bytes for byte-compare but skips JSON.parse and Zod.
      const second = await store.load(binding);
      expect(second.state).toBe('loaded');
      if (second.state !== 'loaded') throw new Error('expected cached descriptor');
      expect(second.descriptor).toBe(first.descriptor);
      expect(store.reads).toBe(2);
      expect(parseSpy).toHaveBeenCalledTimes(1);

      // Past the 3 s racy-stat window: pure stat hit performs zero file reads and zero JSON parses.
      clockMs += 4_000;
      const third = await store.load(binding);
      expect(third.state).toBe('loaded');
      if (third.state !== 'loaded') throw new Error('expected stat-cached descriptor');
      expect(third.descriptor).toBe(first.descriptor);
      expect(store.reads).toBe(2);
      expect(parseSpy).toHaveBeenCalledTimes(1);

      // Negative control for clock skew: a file timestamp in the future stays fail-closed and re-reads bytes.
      clockMs -= 10_000;
      const skewed = await store.load(binding);
      expect(skewed.state).toBe('loaded');
      if (skewed.state !== 'loaded') throw new Error('expected skewed descriptor');
      expect(skewed.descriptor).toBe(first.descriptor);
      expect(store.reads).toBe(3);
      expect(parseSpy).toHaveBeenCalledTimes(1);

      // Same-size in-place rewrite within < 3 s (even with mtime restored) invalidates cache immediately.
      clockMs = Date.now();
      await writeFile(path, bodyV2SameSize);
      await utimes(path, initialStat.atime, initialStat.mtime);
      const rewritten = await store.load(binding);
      expect(rewritten.state).toBe('loaded');
      if (rewritten.state !== 'loaded') throw new Error('expected reloaded descriptor');
      expect(rewritten.descriptor.revision).toBe('2');
      expect(rewritten.descriptor).not.toBe(first.descriptor);
      expect(parseSpy).toHaveBeenCalledTimes(2);

      // Binding service mismatch is still refused on cached descriptors without poisoning the valid service.
      expect(
        await store.load(makeBinding(path, socketPath, 'example.other')),
      ).toMatchObject({
        state: 'invalid',
        detail: expect.stringContaining("does not match binding 'example.other'"),
      });
      expect((await store.load(binding)).state).toBe('loaded');
    } finally {
      parseSpy.mockRestore();
    }

    // Invalid JSON evicts prior cache, preserves parser SyntaxError cause, and is never cached.
    await writeFile(path, '{ "service": "example.cache", ');
    const damaged = await store.load(binding);
    expect(damaged).toMatchObject({
      state: 'invalid',
      detail: expect.stringContaining('SyntaxError'),
    });
    const readsBeforeSecondDamaged = store.reads;
    clockMs += 10_000;
    expect((await store.load(binding)).state).toBe('invalid');
    expect(store.reads).toBe(readsBeforeSecondDamaged + 1);

    // Non-regular file falls through to `readRegularFile` (`not-regular -> invalid`) and evicts cache.
    await writeFile(path, bodyV1);
    expect((await store.load(binding)).state).toBe('loaded');
    await unlink(path);
    await mkdir(path);
    expect(await store.load(binding)).toMatchObject({
      state: 'invalid',
      detail: expect.stringContaining('Not a regular file'),
    });

    // Missing path is `unavailable` and evicts cache.
    await rm(path, { recursive: true, force: true });
    expect((await store.load(binding)).state).toBe('unavailable');

    // Bounded cache capacity (256 entries): loading 260 distinct paths evicts the oldest entry.
    const capDir = join(root, 'cap');
    await mkdir(capDir);
    let capClockMs = Date.now();
    const boundedStore = new CountingDescriptorStore(() => capClockMs);
    const paths: string[] = [];
    for (let index = 0; index < 260; index += 1) {
      const entryPath = join(capDir, `desc-${index}.json`);
      paths.push(entryPath);
      await writeFile(entryPath, bodyV1);
      expect((await boundedStore.load(makeBinding(entryPath, socketPath))).state).toBe(
        'loaded',
      );
    }
    expect(boundedStore.reads).toBe(260);
    // Past the racy-stat window of the last file, however long writing them all took.
    capClockMs = Date.now() + 5_000;
    // Newest entry is still cached (pure stat hit, zero reads).
    const newestPath = paths[259];
    const oldestPath = paths[0];
    if (newestPath === undefined || oldestPath === undefined)
      throw new Error('missing cap paths');
    expect((await boundedStore.load(makeBinding(newestPath, socketPath))).state).toBe(
      'loaded',
    );
    expect(boundedStore.reads).toBe(260);
    // Oldest entry was evicted when capacity exceeded 256, so loading it re-reads from disk.
    expect((await boundedStore.load(makeBinding(oldestPath, socketPath))).state).toBe(
      'loaded',
    );
    expect(boundedStore.reads).toBe(261);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test('agent trace batchers flush on terminal/failure/flush(), split under tight rotation, and bypass for queueLimit <= 2', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-trace-batch-unit-'));
  const servicePath = join(root, 'service.jsonl');
  const pubPath = join(root, 'pub.jsonl');
  const tightPath = join(root, 'tight.jsonl');
  const tinyQueuePath = join(root, 'tiny.jsonl');

  const serviceAudit = await createAudit(servicePath, 2048, {
    maxBytes: 8 * 1024 * 1024,
    keep: 2,
  });
  const pubAudit = await createAudit(pubPath, 2048, {
    maxBytes: 8 * 1024 * 1024,
    keep: 2,
  });
  const tightAudit = await createAudit(tightPath, 2048, { maxBytes: 1024, keep: 8 });
  const tinyAudit = await createAudit(tinyQueuePath, 2, {
    maxBytes: 8 * 1024 * 1024,
    keep: 2,
  });

  try {
    const sTrace = serviceTrace(serviceAudit, 'reader');
    const traceId = crypto.randomUUID();
    const requestId = crypto.randomUUID();
    const okOutcome = ServiceOutcomeSchema.parse({
      status: 'response',
      delivery: 'received',
      httpStatus: 200,
      payload: '{}',
    });

    // Incomplete trace stays buffered in `queued` until terminal or explicit `audit.flush()`.
    sTrace({ traceId }, 'door-entry', 0);
    expect(serviceAudit.status().queued).toBe(1);
    sTrace(
      { traceId, to: 'worker', service: 'example.cache', operation: 'read' },
      'door-parsed',
      1,
    );
    sTrace(
      {
        traceId,
        id: requestId,
        to: 'worker',
        service: 'example.cache',
        operation: 'read',
      },
      'lane-dispatch',
      2,
    );
    sTrace(
      {
        traceId,
        id: requestId,
        to: 'worker',
        service: 'example.cache',
        operation: 'read',
      },
      'lane-result',
      3,
      okOutcome,
    );
    sTrace(
      { traceId, to: 'worker', service: 'example.cache', operation: 'read' },
      'door-result',
      4,
      okOutcome,
    );
    sTrace({ traceId }, 'door-terminal', 5, okOutcome);

    // Failure phase flushes immediately without waiting for door-terminal.
    const failedTraceId = crypto.randomUUID();
    sTrace({ traceId: failedTraceId }, 'door-entry', 0);
    sTrace(
      {
        traceId: failedTraceId,
        to: 'worker',
        service: 'example.cache',
        operation: 'read',
      },
      'lane-result',
      2,
      serviceFailure('denied'),
    );

    // Non-terminal pending trace is flushed cleanly by `await audit.flush()`.
    const pendingTraceId = crypto.randomUUID();
    sTrace({ traceId: pendingTraceId }, 'door-entry', 0);
    expect(serviceAudit.status().queued).toBeGreaterThanOrEqual(1);
    await serviceAudit.flush();
    expect(serviceAudit.status().queued).toBe(0);
    expect(serviceAudit.status().dropped).toBe(0);

    const serviceLines = (await readFile(servicePath, 'utf8')).trim().split('\n');
    const serviceRawEvents = serviceLines.map((line) => JSON.parse(line).event);
    expect(serviceRawEvents.some((event) => event.kind === 'service-phase-batch')).toBe(
      true,
    );
    // 6 caller phases + 2 failed phases + 1 pending phase = 9 logical phases packed into 3 frames.
    expect(serviceLines).toHaveLength(3);
    const expandedService = serviceTraceRecords(serviceRawEvents);
    expect(expandedService).toHaveLength(9);
    // Fields absent before body parsing remain absent after batch normalization.
    expect(expandedService[0]).toMatchObject({ traceId, phase: 'door-entry' });
    expect(expandedService[0]?.target).toBeUndefined();
    expect(expandedService[0]?.service).toBeUndefined();
    expect(expandedService[0]?.operation).toBeUndefined();
    expect(expandedService[0]?.requestId).toBeUndefined();
    expect(expandedService[1]).toMatchObject({
      traceId,
      phase: 'door-parsed',
      target: 'worker',
      service: 'example.cache',
      operation: 'read',
    });
    expect(expandedService[2]?.requestId).toBe(requestId);
    expect(expandedService[5]).toMatchObject({
      traceId,
      phase: 'door-terminal',
      outcome: 'received',
    });
    expect(expandedService[5]?.target).toBeUndefined();

    // Publication batch packs door + lane phases into one frame and drains pending batches on flush().
    const pTrace = publicationTrace(pubAudit, 'worker');
    const pubTuple = { topic: 'generic.burst', bootId: crypto.randomUUID(), seq: 1 };
    pTrace(pubTuple, 'door-received', { elapsedMs: 0 });
    pTrace(pubTuple, 'lane-dispatch', { lane: 'primary', elapsedMs: 0 });
    pTrace(pubTuple, 'lane-result', {
      lane: 'primary',
      elapsedMs: 2,
      outcome: 'accepted',
    });
    pTrace(pubTuple, 'door-response-ready', {
      elapsedMs: 3,
      outcome: 'accepted',
      callerAborted: false,
    });
    const pendingPubTuple = { topic: 'generic.burst', bootId: pubTuple.bootId, seq: 2 };
    pTrace(pendingPubTuple, 'door-received', { elapsedMs: 0 });
    await pubAudit.flush();
    expect(pubAudit.status().dropped).toBe(0);
    const pubLines = (await readFile(pubPath, 'utf8')).trim().split('\n');
    expect(pubLines).toHaveLength(2);
    expect(JSON.parse(pubLines[0] ?? 'null').event.kind).toBe('publication-phase-batch');
    const expandedPub = publicationTraceRecords(
      pubLines.map((line) => JSON.parse(line).event),
    );
    expect(expandedPub.map((entry) => entry.phase)).toEqual([
      'door-received',
      'lane-dispatch',
      'lane-result',
      'door-response-ready',
      'door-received',
    ]);

    // Small `rotation.maxBytes` splits large batches instead of refusing valid phases.
    const tightTrace = serviceTrace(tightAudit, 'worker');
    const tightTraceId = crypto.randomUUID();
    const tightReqId = crypto.randomUUID();
    const tightRoute = {
      traceId: tightTraceId,
      id: tightReqId,
      to: 'worker',
      service: 'example.cache',
      operation: 'read',
    };
    tightTrace(tightRoute, 'target-received', 0);
    tightTrace(tightRoute, 'descriptor-start', 1);
    tightTrace(tightRoute, 'descriptor-end', 2);
    tightTrace(tightRoute, 'admitted', 3);
    tightTrace(tightRoute, 'endpoint-start', 4);
    tightTrace(tightRoute, 'endpoint-end', 5);
    tightTrace(tightRoute, 'http-start', 6);
    tightTrace(tightRoute, 'http-headers', 7);
    tightTrace(tightRoute, 'body-start', 8);
    tightTrace(tightRoute, 'body-end', 9);
    tightTrace(tightRoute, 'terminal', 10, okOutcome);
    await tightAudit.flush();
    expect(tightAudit.status().dropped).toBe(0);
    expect(tightAudit.status().writeFailures).toBe(0);
    expect(tightAudit.status().journal.bytes).toBeLessThanOrEqual(1024);
    const tightRawEvents = await readAllJournalEvents(root, 'tight.jsonl');
    const expandedTight = serviceTraceRecords(tightRawEvents);
    expect(expandedTight.map((entry) => entry.phase)).toEqual([
      'target-received',
      'descriptor-start',
      'descriptor-end',
      'admitted',
      'endpoint-start',
      'endpoint-end',
      'http-start',
      'http-headers',
      'body-start',
      'body-end',
      'terminal',
    ]);
    expect(
      expandedTight.every(
        (entry) => entry.traceId === tightTraceId && entry.requestId === tightReqId,
      ),
    ).toBe(true);

    // Negative control: `queueLimit <= 2` bypasses batching so drop ceilings stay directly observable.
    const tinyServiceTrace = serviceTrace(tinyAudit, 'reader');
    const tinyTraceId = crypto.randomUUID();
    for (let index = 0; index < 20; index += 1) {
      tinyServiceTrace({ traceId: tinyTraceId }, 'door-parsed', index);
    }
    await tinyAudit.flush();
    expect(tinyAudit.status().dropped).toBeGreaterThan(0);

    // Negative control: batch schemas remain strict against extra fields and empty phases.
    expect(
      ServicePhaseBatchSchema.safeParse({
        kind: 'service-phase-batch',
        node: 'reader',
        traceId,
        phases: [],
      }).success,
    ).toBe(false);
    expect(
      ServicePhaseBatchSchema.safeParse({
        kind: 'service-phase-batch',
        node: 'reader',
        traceId,
        phases: [
          {
            phase: 'door-entry',
            elapsedMs: 0,
            ts: new Date().toISOString(),
            payload: 'SECRET',
          },
        ],
      }).success,
    ).toBe(false);
    expect(
      PublicationPhaseBatchSchema.safeParse({
        kind: 'publication-phase-batch',
        producer: 'worker',
        topic: 'generic.burst',
        bootId: pubTuple.bootId,
        seq: 0,
        phases: [
          {
            phase: 'door-received',
            lane: null,
            elapsedMs: 0,
            outcome: 'pending',
            callerAborted: false,
            ts: new Date().toISOString(),
            cursor: 'SECRET',
          },
        ],
      }).success,
    ).toBe(false);
  } finally {
    await serviceAudit.close();
    await pubAudit.close();
    await tightAudit.close();
    await tinyAudit.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('audit.write fallback splits oversized service-phase-batch and publication-phase-batch across generations and counts empty-batch refusal truthfully', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-audit-batch-split-'));
  const serviceSplitPath = join(root, 'service-split.jsonl');
  const pubSplitPath = join(root, 'pub-split.jsonl');
  const serviceSplitAudit = await createAudit(serviceSplitPath, 2048, {
    maxBytes: 1024,
    keep: 16,
  });
  const pubSplitAudit = await createAudit(pubSplitPath, 2048, {
    maxBytes: 1024,
    keep: 16,
  });

  try {
    const traceId = crypto.randomUUID();
    const requestId = crypto.randomUUID();
    const now = new Date().toISOString();
    const servicePhaseNames = [
      'door-entry',
      'door-parsed',
      'lane-dispatch',
      'target-received',
      'descriptor-start',
      'descriptor-end',
      'admitted',
      'endpoint-start',
      'endpoint-end',
      'http-start',
      'http-headers',
      'body-start',
      'body-end',
      'terminal',
    ] as const;
    const oversizedServiceBatch: AuditEvent = {
      kind: 'service-phase-batch',
      node: 'worker',
      traceId,
      requestId,
      target: 'worker',
      service: 'example.cache.oversized',
      operation: 'read',
      phases: servicePhaseNames.map((phase, index) => ({
        phase,
        elapsedMs: index,
        ts: now,
        ...(phase === 'terminal' ? { outcome: 'received' } : {}),
      })),
    };
    // Exceeds the 1024-byte rotation ceiling on its own so only the fallback split in `audit.ts`
    // can deliver all phases without an oversized refusal.
    expect(Buffer.byteLength(JSON.stringify(oversizedServiceBatch))).toBeGreaterThan(
      1024,
    );
    serviceSplitAudit.write(oversizedServiceBatch);
    await serviceSplitAudit.flush();
    expect(serviceSplitAudit.status().dropped).toBe(0);
    expect(serviceSplitAudit.status().writeFailures).toBe(0);
    expect(serviceSplitAudit.status().journal.rotations).toBeGreaterThan(0);

    const rawServiceEvents = await readAllJournalEvents(root, 'service-split.jsonl');
    expect(rawServiceEvents.every((event) => event.kind === 'service-phase')).toBe(true);
    const expandedService = serviceTraceRecords(rawServiceEvents);
    expect(expandedService.map((entry) => entry.phase)).toEqual([...servicePhaseNames]);
    expect(
      expandedService.every(
        (entry) =>
          entry.traceId === traceId &&
          entry.requestId === requestId &&
          entry.target === 'worker' &&
          entry.service === 'example.cache.oversized' &&
          entry.operation === 'read',
      ),
    ).toBe(true);

    const bootId = crypto.randomUUID();
    const pubPhases = Array.from({ length: 10 }, (_, index) => ({
      phase:
        index === 0
          ? ('door-received' as const)
          : index === 9
            ? ('door-response-ready' as const)
            : ('lane-dispatch' as const),
      requestId: `req-${index}`,
      lane: 'primary',
      elapsedMs: index,
      outcome: index === 9 ? ('accepted' as const) : ('pending' as const),
      callerAborted: false,
      ts: now,
    }));
    const oversizedPubBatch: AuditEvent = {
      kind: 'publication-phase-batch',
      producer: 'worker',
      topic: 'generic.burst',
      bootId,
      seq: 7,
      phases: pubPhases,
    };
    expect(Buffer.byteLength(JSON.stringify(oversizedPubBatch))).toBeGreaterThan(1024);
    pubSplitAudit.write(oversizedPubBatch);
    await pubSplitAudit.flush();
    expect(pubSplitAudit.status().dropped).toBe(0);
    expect(pubSplitAudit.status().writeFailures).toBe(0);
    expect(pubSplitAudit.status().journal.rotations).toBeGreaterThan(0);

    const rawPubEvents = await readAllJournalEvents(root, 'pub-split.jsonl');
    expect(rawPubEvents.every((event) => event.kind === 'publication-phase')).toBe(true);
    const expandedPub = publicationTraceRecords(rawPubEvents);
    expect(expandedPub).toHaveLength(pubPhases.length);
    expect(expandedPub.map((entry) => entry.requestId)).toEqual(
      pubPhases.map((row) => row.requestId),
    );
    expect(expandedPub.every((entry) => entry.bootId === bootId && entry.seq === 7)).toBe(
      true,
    );

    // Negative control: a refused batch with empty `phases` must count as 1 drop, never subtract -1.
    serviceSplitAudit.write({
      kind: 'service-phase-batch',
      node: 'worker',
      traceId,
      phases: [],
    });
    await serviceSplitAudit.flush();
    expect(serviceSplitAudit.status().dropped).toBe(1);
  } finally {
    await serviceSplitAudit.close();
    await pubSplitAudit.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('burst RPC and publication traffic through live broker and agents loses zero audit phases', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-audit-burst-'));
  const ownerSocket = join(root, 'owner.sock');
  const descriptorPath = join(root, 'descriptor.json');
  const descriptor = makeDescriptor('1', 5_000);
  const topic = 'generic.burst-events';
  const grant: ServiceGrant = {
    caller: 'reader',
    target: 'worker',
    service: descriptor.service,
    scope: { kind: 'service-read' },
  };
  await writeFile(descriptorPath, JSON.stringify(descriptor));

  const owner = bindUnixSocket({ path: ownerSocket, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      fetch: createServiceIngress({
        descriptor,
        handler: async (request) => {
          const text = await request.text();
          return new Response(text, {
            status: 200,
            headers: { 'content-type': 'application/json' },
          });
        },
      }),
    }),
  );

  const policy = ServicePolicySchema.parse({
    bindings: [makeBinding(descriptorPath, ownerSocket)],
    grants: [grant],
  });
  const token = 'audit-burst-token'.padEnd(40, 'x');
  const port = freePort();
  const broker = await startBroker(
    brokerConfig(
      { reader: token, worker: token },
      {
        port,
        serviceGrants: [grant],
        capabilities: {
          worker: [{ operation: 'publish', targets: ['worker'] }],
          reader: [{ operation: 'subscribe', targets: ['worker'] }],
        },
        topics: {
          [topic]: {
            producer: 'worker',
            subscribers: ['reader'],
            delivery: 'ordered',
            maxEventsPerSecond: 1_000,
          },
        },
      },
    ),
  );
  const brokers = [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }];
  const worker = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'worker',
      brokers,
      services: policy,
      events: { publish: [topic], subscribe: [] },
      agentSocket: join(root, 'worker.sock'),
    }),
  );
  const reader = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'reader',
      brokers,
      events: { publish: [], subscribe: [topic] },
      agentSocket: join(root, 'reader.sock'),
    }),
  );
  const readerClient = createWireClient({ socketPath: join(root, 'reader.sock') });
  const workerClient = createWireClient({ socketPath: join(root, 'worker.sock') });

  try {
    await waitConnected(reader, worker);

    // 300 unary RPCs at concurrency 16 (previously 17 unbatched records/call overflowed queueLimit 256).
    const rpcTotal = 300;
    let nextRpc = 0;
    const rpcWorkers = Array.from({ length: 16 }, async () => {
      while (nextRpc < rpcTotal) {
        const index = nextRpc;
        nextRpc += 1;
        const result = await readerClient.invokeService({
          to: 'worker',
          service: descriptor.service,
          revision: '1',
          operation: 'read',
          payload: JSON.stringify({ sentinel: 'PRIVATE-RPC-PAYLOAD', index }),
          timeoutMs: 5_000,
        });
        expect(result.outcome.status).toBe('response');
      }
    });
    await Promise.all(rpcWorkers);

    // 200 sequential publications on an ordered topic (previously 7 unbatched records/event overflowed queueLimit 256).
    const publishTotal = 200;
    const bootId = crypto.randomUUID();
    for (let seq = 0; seq < publishTotal; seq += 1) {
      const ack = await workerClient.publish({
        topic,
        bootId,
        seq,
        data: JSON.stringify({ sentinel: 'PRIVATE-EVENT-PAYLOAD', seq }),
      });
      expect(ack).toMatchObject({ ok: true });
    }

    // Wait on observable condition (empty audit queues), never a fixed sleep.
    expect(
      await until(async () => {
        const [rStatus, wStatus] = await Promise.all([
          readerClient.status(),
          workerClient.status(),
        ]);
        return (
          rStatus.serviceAudit?.queued === 0 &&
          wStatus.serviceAudit?.queued === 0 &&
          wStatus.publicationAudit?.queued === 0
        );
      }, 15_000),
    ).toBe(true);

    const [rStatus, wStatus] = await Promise.all([
      readerClient.status(),
      workerClient.status(),
    ]);
    expect(rStatus.serviceAudit?.dropped).toBe(0);
    expect(rStatus.serviceAudit?.writeFailures).toBe(0);
    expect(wStatus.serviceAudit?.dropped).toBe(0);
    expect(wStatus.serviceAudit?.writeFailures).toBe(0);
    expect(wStatus.publicationAudit?.dropped).toBe(0);
    expect(wStatus.publicationAudit?.writeFailures).toBe(0);

    // Stop agents so open minute-summary windows flush deterministically before reading totals.
    readerClient.close();
    workerClient.close();
    await reader.stop();
    await worker.stop();

    const readerAuditText = await readFile(
      join(root, 'reader.sock.service-audit.jsonl'),
      'utf8',
    );
    const workerAuditText = await readFile(
      join(root, 'worker.sock.service-audit.jsonl'),
      'utf8',
    );
    const pubAuditText = await readFile(
      join(root, 'worker.sock.publication-audit.jsonl'),
      'utf8',
    );
    expect(readerAuditText).not.toContain('PRIVATE-RPC-PAYLOAD');
    expect(workerAuditText).not.toContain('PRIVATE-RPC-PAYLOAD');
    expect(pubAuditText).not.toContain('PRIVATE-EVENT-PAYLOAD');

    const readerRaw = readerAuditText
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line).event);
    const workerRaw = workerAuditText
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line).event);
    const pubRaw = pubAuditText
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line).event);

    expect(readerRaw.some((event) => event.kind === 'service-phase-batch')).toBe(true);
    expect(readerRaw.some((event) => event.kind === 'service-summary')).toBe(true);
    expect(workerRaw.some((event) => event.kind === 'service-phase-batch')).toBe(true);
    expect(workerRaw.some((event) => event.kind === 'service-summary')).toBe(true);
    expect(pubRaw.some((event) => event.kind === 'publication-phase-batch')).toBe(true);
    expect(pubRaw.some((event) => event.kind === 'publication-summary')).toBe(true);

    // Summarization folds repetitive fast calls while preserving exact counts across full + summary records.
    expect(readerRaw.length).toBeLessThan(30);
    expect(workerRaw.length).toBeLessThan(30);
    expect(pubRaw.length).toBeLessThan(20);
    expect(serviceTraceCounts(readerRaw).callerTotal).toBe(rpcTotal);
    expect(serviceTraceCounts(workerRaw).targetTotal).toBe(rpcTotal);
    expect(publicationTraceCounts(pubRaw).doorTotal).toBe(publishTotal);
  } finally {
    readerClient.close();
    workerClient.close();
    await reader.stop();
    await worker.stop();
    await broker.stop();
    owner.stop(true);
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);

test('ServiceExecutor pools Unix transports and evicts them on policy change, chmod 0o666, socket replacement, and drain', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-executor-pool-'));
  const socketPath = join(root, 'owner.sock');
  const descriptorPath = join(root, 'descriptor.json');
  const descriptor = makeDescriptor('1', 5_000);
  await writeFile(descriptorPath, JSON.stringify(descriptor));

  let generation = 1;
  const startOwner = (gen: number) =>
    bindUnixSocket({ path: socketPath, mode: 0o600 }, (unix) =>
      Bun.serve({
        unix,
        fetch: createServiceIngress({
          descriptor,
          handler: (request) => {
            const { pathname } = new URL(request.url);
            if (pathname === '/cache/stream') {
              return new Response('{"seq":1}\n', {
                status: 200,
                headers: { 'content-type': 'application/x-ndjson' },
              });
            }
            return Response.json({ generation: gen });
          },
        }),
      }),
    );

  let owner = startOwner(generation);
  const grant: ServiceGrant = {
    caller: 'reader',
    target: 'worker',
    service: descriptor.service,
    scope: { kind: 'service-read' },
  };
  const policy = ServicePolicySchema.parse({
    bindings: [makeBinding(descriptorPath, socketPath)],
    grants: [grant],
  });
  const executor = new ObservedServiceExecutor(policy, 'worker');
  const makeCall = (operation: 'read' | 'stream' = 'read'): ServiceRoute => ({
    id: crypto.randomUUID(),
    from: 'reader',
    to: 'worker',
    service: descriptor.service,
    revision: '1',
    operation,
    payload: '{}',
    timeoutMs: 2_000,
  });

  try {
    // 1. Sequential and concurrent unary calls reuse one pooled transport and never close it per call.
    const seq1 = await executor.execute(makeCall(), new AbortController().signal);
    const seq2 = await executor.execute(makeCall(), new AbortController().signal);
    expect(seq1).toMatchObject({
      status: 'response',
      payload: JSON.stringify({ generation: 1 }),
    });
    expect(seq2).toMatchObject({
      status: 'response',
      payload: JSON.stringify({ generation: 1 }),
    });
    const concurrent = await Promise.all(
      Array.from({ length: 8 }, () =>
        executor.execute(makeCall(), new AbortController().signal),
      ),
    );
    expect(concurrent.every((outcome) => outcome.status === 'response')).toBe(true);
    expect(executor.transports).toHaveLength(1);
    const unaryTransport = executor.transports[0];
    if (unaryTransport === undefined) throw new Error('expected pooled unary transport');
    expect(unaryTransport.closed).toBe(false);

    // 2. Streaming calls share the same pooled transport via `withOptions(...)` and closing one stream never closes it.
    const stream1 = await executor.openStream(
      makeCall('stream'),
      new AbortController().signal,
    );
    if (!stream1.accepted) throw new Error('expected stream1 accepted');
    expect(await stream1.response.text()).toBe('{"seq":1}\n');
    await stream1.close();
    expect(executor.transports).toHaveLength(1);
    expect(unaryTransport.closed).toBe(false);
    expect(executor.configs[0]?.rejectWorldAccessible).toBe(true);

    const stream2 = await executor.openStream(
      makeCall('stream'),
      new AbortController().signal,
    );
    if (!stream2.accepted) throw new Error('expected stream2 accepted');
    expect(await stream2.response.text()).toBe('{"seq":1}\n');
    await stream2.close();
    expect(executor.transports).toHaveLength(1);
    expect(unaryTransport.closed).toBe(false);

    // 3. Equivalent policy refresh preserves the pool; a real policy replacement closes and evicts all transports.
    executor.replacePolicy({
      bindings: policy.bindings.map((entry) => ({ ...entry })),
      grants: policy.grants.map((entry) => ({ ...entry })),
    });
    expect(unaryTransport.closed).toBe(false);
    expect(
      (await executor.execute(makeCall(), new AbortController().signal)).status,
    ).toBe('response');
    expect(executor.transports).toHaveLength(1);

    const updatedPolicy = ServicePolicySchema.parse({
      bindings: policy.bindings.map((entry) => ({
        ...entry,
        limits: { ...entry.limits, timeoutMs: 4_000 },
      })),
      grants: policy.grants,
    });
    executor.replacePolicy(updatedPolicy);
    expect(unaryTransport.closed).toBe(true);

    expect(
      (await executor.execute(makeCall(), new AbortController().signal)).status,
    ).toBe('response');
    expect(executor.transports).toHaveLength(2);
    const afterPolicyTransport = executor.transports[1];
    if (afterPolicyTransport === undefined)
      throw new Error('expected fresh transport after policy change');
    expect(afterPolicyTransport.closed).toBe(false);

    // 4. Insecure socket permissions (`chmod 0o666`) fail closed and immediately evict & close pooled transports.
    await chmod(socketPath, 0o666);
    expect(
      await executor.execute(makeCall(), new AbortController().signal),
    ).toMatchObject({
      status: 'failure',
      code: 'denied',
      delivery: 'not-dispatched',
    });
    expect(afterPolicyTransport.closed).toBe(true);

    // Restoring private mode creates a new transport cleanly.
    await chmod(socketPath, 0o600);
    expect(
      (await executor.execute(makeCall(), new AbortController().signal)).status,
    ).toBe('response');
    expect(executor.transports).toHaveLength(3);
    const beforeReplaceTransport = executor.transports[2];
    if (beforeReplaceTransport === undefined)
      throw new Error('expected transport after chmod restore');
    expect(beforeReplaceTransport.closed).toBe(false);

    // 5. Replacing the socket file, which on Linux may take the inode number of the old one, evicts & closes the old pooled transport and dials the replacement owner.
    owner.stop(true);
    await rm(socketPath, { force: true });
    generation = 2;
    owner = startOwner(generation);
    const afterReplace = await executor.execute(makeCall(), new AbortController().signal);
    expect(afterReplace).toMatchObject({
      status: 'response',
      payload: JSON.stringify({ generation: 2 }),
    });
    expect(beforeReplaceTransport.closed).toBe(true);
    expect(executor.transports).toHaveLength(4);
    const replacementTransport = executor.transports[3];
    if (replacementTransport === undefined)
      throw new Error('expected replacement transport');
    expect(replacementTransport.closed).toBe(false);

    // 6. `drain()` closes every remaining pooled transport.
    await executor.drain();
    expect(executor.transports.every((transport) => transport.closed)).toBe(true);
  } finally {
    await executor.drain();
    owner.stop(true);
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);

test('ServiceExecutor usePolicy retires pooled transports non-disruptively for in-flight unary calls and active streams', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-executor-retire-'));
  const socketA = join(root, 'owner-a.sock');
  const socketB = join(root, 'owner-b.sock');
  const descriptorAPath = join(root, 'descriptor-a.json');
  const descriptorBPath = join(root, 'descriptor-b.json');
  const descriptorA = makeDescriptor('1', 5_000, 'example.service-a');
  const descriptorB = makeDescriptor('1', 5_000, 'example.service-b');
  await writeFile(descriptorAPath, JSON.stringify(descriptorA));
  await writeFile(descriptorBPath, JSON.stringify(descriptorB));

  const unaryEntered = Promise.withResolvers<void>();
  const unaryRelease = Promise.withResolvers<void>();
  const streamEntered = Promise.withResolvers<void>();
  const streamRelease = Promise.withResolvers<void>();
  const drainStreamEntered = Promise.withResolvers<void>();

  const ownerA = bindUnixSocket({ path: socketA, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      fetch: createServiceIngress({
        descriptor: descriptorA,
        handler: async (request) => {
          const { pathname } = new URL(request.url);
          const body = ModeSchema.parse(await request.json());
          if (pathname === '/cache/read') {
            if (body.mode === 'hold') {
              unaryEntered.resolve();
              await unaryRelease.promise;
              return Response.json({ held: true });
            }
            return Response.json({ immediate: true });
          }
          if (pathname === '/cache/stream') {
            const encoder = new TextEncoder();
            if (body.mode === 'drain') {
              const stream = new ReadableStream<Uint8Array>({
                start(controller) {
                  controller.enqueue(encoder.encode('{"drain":1}\n'));
                  drainStreamEntered.resolve();
                  request.signal.addEventListener(
                    'abort',
                    () => {
                      try {
                        controller.close();
                      } catch {
                        // Already closed or errored on abort.
                      }
                    },
                    { once: true },
                  );
                },
              });
              return new Response(stream, {
                status: 200,
                headers: { 'content-type': 'application/x-ndjson' },
              });
            }
            const stream = new ReadableStream<Uint8Array>({
              async start(controller) {
                controller.enqueue(encoder.encode('{"chunk":1}\n'));
                streamEntered.resolve();
                await streamRelease.promise;
                controller.enqueue(encoder.encode('{"chunk":2}\n'));
                controller.close();
              },
            });
            return new Response(stream, {
              status: 200,
              headers: { 'content-type': 'application/x-ndjson' },
            });
          }
          return new Response('not-found', { status: 404 });
        },
      }),
    }),
  );

  const ownerB = bindUnixSocket({ path: socketB, mode: 0o600 }, (unix) =>
    Bun.serve({
      unix,
      fetch: createServiceIngress({
        descriptor: descriptorB,
        handler: () => Response.json({ service: 'b' }),
      }),
    }),
  );

  const grantA: ServiceGrant = {
    caller: 'reader',
    target: 'worker',
    service: descriptorA.service,
    scope: { kind: 'service-read' },
  };
  const grantB: ServiceGrant = {
    caller: 'reader',
    target: 'worker',
    service: descriptorB.service,
    scope: { kind: 'service-read' },
  };
  const bindingA = makeBinding(descriptorAPath, socketA, descriptorA.service);
  const bindingB = makeBinding(descriptorBPath, socketB, descriptorB.service);
  const initialPolicy = ServicePolicySchema.parse({
    bindings: [bindingA],
    grants: [grantA],
  });
  const policyWithB = ServicePolicySchema.parse({
    bindings: [bindingA, bindingB],
    grants: [grantA, grantB],
  });
  const policyWithUpdatedB = ServicePolicySchema.parse({
    bindings: [
      bindingA,
      { ...bindingB, limits: { ...bindingB.limits, timeoutMs: 4_000 } },
    ],
    grants: [grantA, grantB],
  });

  const executor = new ObservedServiceExecutor(initialPolicy, 'worker');
  const makeCallA = (operation: 'read' | 'stream', payload: string): ServiceRoute => ({
    id: crypto.randomUUID(),
    from: 'reader',
    to: 'worker',
    service: descriptorA.service,
    revision: '1',
    operation,
    payload,
    timeoutMs: 5_000,
  });

  let openDrainStream: Awaited<ReturnType<ServiceExecutor['openStream']>> | undefined;
  try {
    // 1. In-flight unary call on service A survives `replacePolicy()` updating service B; a new call
    //    opens a fresh transport under the new edition while the retired transport closes once drained.
    const heldCall = executor.execute(
      makeCallA('read', JSON.stringify({ mode: 'hold' })),
      new AbortController().signal,
    );
    await unaryEntered.promise;
    expect(executor.transports).toHaveLength(1);
    const retiredUnaryTransport = executor.transports[0];
    if (retiredUnaryTransport === undefined)
      throw new Error('expected initial unary transport');
    expect(retiredUnaryTransport.closed).toBe(false);

    executor.replacePolicy(policyWithB);
    expect(retiredUnaryTransport.closed).toBe(false);

    const freshCall = await executor.execute(
      makeCallA('read', JSON.stringify({ mode: 'immediate' })),
      new AbortController().signal,
    );
    expect(freshCall).toMatchObject({
      status: 'response',
      httpStatus: 200,
      payload: JSON.stringify({ immediate: true }),
    });
    expect(executor.transports).toHaveLength(2);
    const freshUnaryTransport = executor.transports[1];
    if (freshUnaryTransport === undefined)
      throw new Error('expected fresh unary transport');
    expect(freshUnaryTransport).not.toBe(retiredUnaryTransport);
    expect(freshUnaryTransport.closed).toBe(false);
    expect(retiredUnaryTransport.closed).toBe(false);

    unaryRelease.resolve();
    const heldOutcome = await heldCall;
    expect(heldOutcome).toMatchObject({
      status: 'response',
      httpStatus: 200,
      payload: JSON.stringify({ held: true }),
    });
    expect(retiredUnaryTransport.closed).toBe(true);
    expect(freshUnaryTransport.closed).toBe(false);

    // 2. Active open stream on service A reuses the current edition's pooled transport, survives
    //    `replacePolicy()`, delivers chunks emitted after the policy update, closes its retired transport
    //    upon `stream.close()`, and next stream opens fresh.
    const stream1 = await executor.openStream(
      makeCallA('stream', JSON.stringify({ mode: 'two-chunk' })),
      new AbortController().signal,
    );
    if (!stream1.accepted) throw new Error('expected stream1 accepted');
    expect(executor.transports).toHaveLength(2);
    // The transport that served the fresh unary call is the one this stream now holds.
    expect(freshUnaryTransport.closed).toBe(false);

    const reader1 = stream1.response.body?.getReader();
    if (reader1 === undefined) throw new Error('expected readable stream body');
    const decoder = new TextDecoder();
    const firstChunk = await reader1.read();
    expect(firstChunk.done).toBe(false);
    expect(decoder.decode(firstChunk.value)).toBe('{"chunk":1}\n');
    await streamEntered.promise;

    executor.replacePolicy(policyWithUpdatedB);
    expect(freshUnaryTransport.closed).toBe(false);

    streamRelease.resolve();
    let tail = '';
    while (true) {
      const next = await reader1.read();
      if (next.done) break;
      tail += decoder.decode(next.value, { stream: true });
    }
    tail += decoder.decode();
    expect(tail).toBe('{"chunk":2}\n');
    expect(freshUnaryTransport.closed).toBe(false);
    await stream1.close();
    expect(freshUnaryTransport.closed).toBe(true);

    // 3. A subsequent stream opens a new transport under the updated edition, and `drain()` still
    //    force-closes any retired transport that remains active at shutdown.
    openDrainStream = await executor.openStream(
      makeCallA('stream', JSON.stringify({ mode: 'drain' })),
      new AbortController().signal,
    );
    if (!openDrainStream.accepted) throw new Error('expected drain stream accepted');
    expect(executor.transports).toHaveLength(3);
    const drainStreamTransport = executor.transports[2];
    if (drainStreamTransport === undefined)
      throw new Error('expected fresh stream transport');
    expect(drainStreamTransport).not.toBe(freshUnaryTransport);
    expect(drainStreamTransport.closed).toBe(false);

    const reader2 = openDrainStream.response.body?.getReader();
    if (reader2 === undefined) throw new Error('expected second readable stream body');
    const drainChunk = await reader2.read();
    expect(drainChunk.done).toBe(false);
    expect(decoder.decode(drainChunk.value)).toBe('{"drain":1}\n');
    await drainStreamEntered.promise;

    executor.replacePolicy(policyWithB);
    expect(drainStreamTransport.closed).toBe(false);

    await executor.drain();
    expect(drainStreamTransport.closed).toBe(true);
    expect(executor.transports.every((transport) => transport.closed)).toBe(true);
    reader2.releaseLock();
    await openDrainStream.close();
  } finally {
    if (openDrainStream?.accepted) await openDrainStream.close();
    await executor.drain();
    ownerA.stop(true);
    ownerB.stop(true);
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
