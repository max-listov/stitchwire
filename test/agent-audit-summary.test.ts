import { expect, test } from 'bun:test';
import { chmod, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createClient, defineContract } from 'stitchkit';
import { createHandler, implement } from 'stitchkit/server';
import { z } from 'zod';
import { createServiceFetch, createWireClient } from '../packages/client/src/index.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import { serviceDescriptorFromContract } from '../packages/contracts/src/service/contract-descriptor.ts';
import { serviceFailure } from '../packages/contracts/src/service/contracts.ts';
import { type Audit, createAudit } from '../packages/runtime/src/broker/audit.ts';
import { AuditRecordSchema } from '../packages/runtime/src/broker/audit-schema.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { serviceAuditRecords } from '../packages/runtime/src/broker/service-audit.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { publicationTrace } from '../packages/runtime/src/node/publication-trace.ts';
import {
  PublicationTraceJournalEventSchema,
  publicationTraceCounts,
} from '../packages/runtime/src/node/publication-trace-schema.ts';
import {
  callerProgramName,
  LatencyHistogram,
} from '../packages/runtime/src/service/audit-summary.ts';
import { serviceTrace } from '../packages/runtime/src/service/trace.ts';
import {
  ServiceTraceJournalEventSchema,
  serviceTraceCounts,
} from '../packages/runtime/src/service/trace-schema.ts';
import { brokerConfig, freePort, waitConnected } from './support.ts';

function readEvents(text: string): unknown[] {
  return text
    .trim()
    .split('\n')
    .filter((line) => line.length > 0)
    .map((line) => JSON.parse(line).event);
}

test('LatencyHistogram estimates p50, p90 and exact max without storing individual samples', () => {
  const hist = new LatencyHistogram();
  // 10,000 samples: 90% in [10, 20) ms, 10% in [100, 200] ms.
  for (let i = 0; i < 9_000; i += 1) hist.record(10 + (i % 10));
  for (let i = 0; i < 1_000; i += 1) hist.record(100 + (i % 101));
  expect(hist.count).toBe(10_000);
  expect(hist.maxMs).toBe(200);
  const p50 = hist.quantile(0.5);
  const p90 = hist.quantile(0.9);
  expect(p50).toBeGreaterThanOrEqual(13);
  expect(p50).toBeLessThanOrEqual(19);
  expect(p90).toBeGreaterThanOrEqual(18);
  expect(p90).toBeLessThanOrEqual(24);
  const single = new LatencyHistogram();
  single.record(42.345);
  expect(single.quantile(0.5)).toBe(42.35);
  expect(single.quantile(0.9)).toBe(42.35);
  expect(single.maxMs).toBe(42.35);
});

test('callerProgramName extracts bounded OS program name and never leaks full path', () => {
  expect(
    callerProgramName({ name: 'worker-cli', executable: '/opt/private/bin/worker-cli' }),
  ).toBe('worker-cli');
  expect(
    callerProgramName({ name: null, executable: '/opt/private/bin/custom-daemon' }),
  ).toBe('custom-daemon');
  expect(callerProgramName({ name: null, executable: null })).toBeUndefined();
});

test('serviceTrace summarizes fast successes and repeated failures, keeps first failure/slow full, separates callerProgram, and bounds keys via overflow', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-svc-summary-'));
  const path = join(root, 'service-audit.jsonl');
  let clockMs = 1_700_000_000_000;
  const audit = await createAudit(
    path,
    2048,
    { maxBytes: 8 * 1024 * 1024, keep: 2 },
    ServiceTraceJournalEventSchema,
  );
  try {
    const trace = serviceTrace(audit, 'reader', {
      summaryWindowMs: 60_000,
      slowThresholdMs: 500,
      sampleEveryN: 10,
      maxSummaryKeys: 4,
      nowMs: () => clockMs,
      nowIso: () => new Date(clockMs).toISOString(),
    });
    const ok = {
      status: 'response' as const,
      delivery: 'received' as const,
      httpStatus: 200,
      payload: '{}',
    };
    const denied = serviceFailure('denied', 'not-dispatched', null, 'policy');
    const progA = {
      pid: 10,
      uid: 1000,
      pidVersion: null,
      executable: '/bin/prog-a',
      name: 'prog-a',
    };
    const progB = {
      pid: 11,
      uid: 1000,
      pidVersion: null,
      executable: '/bin/prog-b',
      name: 'prog-b',
    };

    const recordCall = (opts: {
      service: string;
      operation: string;
      elapsedMs: number;
      outcome: typeof ok | typeof denied;
      callerProcess: typeof progA;
    }) => {
      const traceId = crypto.randomUUID();
      const base = {
        traceId,
        to: 'worker',
        service: opts.service,
        operation: opts.operation,
        callerProcess: opts.callerProcess,
      };
      trace({ traceId, callerProcess: opts.callerProcess }, 'door-entry', 0);
      trace(base, 'door-parsed', 1);
      trace(base, 'door-result', opts.elapsedMs - 0.5, opts.outcome);
      trace(base, 'door-terminal', opts.elapsedMs, opts.outcome);
    };

    // 25 fast successes for prog-a -> full on #1, #11, #21 (3 full, 22 folded).
    for (let i = 0; i < 25; i += 1) {
      recordCall({
        service: 'example.alpha',
        operation: 'read',
        elapsedMs: 10 + i,
        outcome: ok,
        callerProcess: progA,
      });
    }
    // 1 slow success for prog-a -> always full (1 full).
    recordCall({
      service: 'example.alpha',
      operation: 'read',
      elapsedMs: 750,
      outcome: ok,
      callerProcess: progA,
    });
    // 15 fast successes for prog-b on the SAME service -> distinct callerProgram bucket (2 full: #1, #11).
    for (let i = 0; i < 15; i += 1) {
      recordCall({
        service: 'example.alpha',
        operation: 'read',
        elapsedMs: 5 + i,
        outcome: ok,
        callerProcess: progB,
      });
    }
    // 12 identical denied failures for prog-a -> 1st full, 11 folded into summary with permanence: 'permanent'.
    for (let i = 0; i < 12; i += 1) {
      recordCall({
        service: 'example.denied',
        operation: 'secret',
        elapsedMs: 4,
        outcome: denied,
        callerProcess: progA,
      });
    }
    // 20 calls spread across 8 extra distinct keys beyond maxSummaryKeys=4 -> overflow preserves exact count!
    for (let k = 0; k < 8; k += 1) {
      for (let j = 0; j < 3; j += 1) {
        recordCall({
          service: `example.extra${k}`,
          operation: 'op',
          elapsedMs: 3,
          outcome: ok,
          callerProcess: progA,
        });
      }
    }

    // Advance past window to verify automatic minute rollover flush.
    clockMs += 61_000;
    recordCall({
      service: 'example.denied',
      operation: 'secret',
      elapsedMs: 6,
      outcome: denied,
      callerProcess: progA,
    });
    await audit.close();

    const raw = readEvents(await readFile(path, 'utf8')).map((ev) =>
      ServiceTraceJournalEventSchema.parse(ev),
    );
    const summaries = raw.filter((ev) => ev.kind === 'service-summary');
    const batches = raw.filter((ev) => ev.kind === 'service-phase-batch');

    // prog-a success summary: 26 total (25 fast + 1 slow), 4 full (#1, #11, #21, slow).
    const alphaA = summaries.find(
      (s) =>
        s.service === 'example.alpha' &&
        s.callerProgram === 'prog-a' &&
        s.outcome === 'received',
    );
    expect(alphaA).toMatchObject({
      count: 26,
      fullCount: 4,
      maxMs: 750,
    });
    // prog-b success summary: 15 total, 2 full (#1, #11).
    const alphaB = summaries.find(
      (s) =>
        s.service === 'example.alpha' &&
        s.callerProgram === 'prog-b' &&
        s.outcome === 'received',
    );
    expect(alphaB).toMatchObject({
      count: 15,
      fullCount: 2,
    });
    // prog-a denied summary: 12 total, 1 full, permanence: 'permanent'.
    const deniedSummary = summaries.find(
      (s) => s.service === 'example.denied' && s.outcome === 'denied',
    );
    expect(deniedSummary).toMatchObject({
      callerProgram: 'prog-a',
      count: 12,
      fullCount: 1,
      permanence: 'permanent',
    });
    // Overflow bucket present and bounded: keyed summaries <= maxSummaryKeys (4).
    const keyedSummaries = summaries.filter((s) => s.overflow !== true);
    const overflowSummaries = summaries.filter((s) => s.overflow === true);
    expect(keyedSummaries.length).toBeLessThanOrEqual(4);
    expect(overflowSummaries.length).toBe(1);

    // Exact total reconciliation: 26 + 15 + 12 + 24 (extra) + 1 (window 2 denied) = 78.
    const counts = serviceTraceCounts(raw);
    expect(counts.callerTotal).toBe(78);
    // Denied in window 2 was written in full (new minute window!).
    const deniedBatches = batches.filter((b) =>
      b.phases.some((p) => p.outcome === 'denied'),
    );
    expect(deniedBatches).toHaveLength(2);
    // Slow call (750 ms) is written in full.
    expect(batches.some((b) => b.phases.some((p) => p.elapsedMs === 750))).toBe(true);
  } finally {
    await audit.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('publicationTrace ignores pending intermediates, folds repeated failures/successes, and never double-counts dual-lane acks', async () => {
  const root = await mkdtemp(join(tmpdir(), 'wire-pub-summary-'));
  const path = join(root, 'pub-audit.jsonl');
  const clockMs = 1_700_000_000_000;
  const audit = await createAudit(
    path,
    2048,
    { maxBytes: 8 * 1024 * 1024, keep: 2 },
    PublicationTraceJournalEventSchema,
  );
  try {
    const trace = publicationTrace(audit, 'm5', {
      summaryWindowMs: 60_000,
      slowThresholdMs: 500,
      sampleEveryN: 20,
      maxSummaryKeys: 4,
      nowMs: () => clockMs,
      nowIso: () => new Date(clockMs).toISOString(),
    });
    const bootId = crypto.randomUUID();
    // 50 dual-lane accepted publications (door-response-ready + trailing prod lane-result).
    for (let seq = 0; seq < 50; seq += 1) {
      const req = { topic: 'example.telemetry', bootId, seq };
      trace(req, 'door-received', {
        elapsedMs: 0,
        outcome: 'pending',
        callerProgram: 'monit',
      });
      trace(req, 'lane-dispatch', { lane: 'dev', elapsedMs: 0, outcome: 'pending' });
      trace(req, 'lane-result', { lane: 'dev', elapsedMs: 12, outcome: 'accepted' });
      trace(req, 'door-response-ready', {
        elapsedMs: 13,
        outcome: 'accepted',
        callerAborted: false,
        callerProgram: 'monit',
      });
      // Trailing second broker lane ack.
      trace(req, 'lane-result', { lane: 'prod', elapsedMs: 15, outcome: 'accepted' });
    }
    // 8 repeated refused publications -> 1st full, 7 folded.
    for (let seq = 50; seq < 58; seq += 1) {
      const req = { topic: 'example.denied', bootId, seq };
      trace(req, 'door-received', {
        elapsedMs: 0,
        outcome: 'pending',
        callerProgram: 'bad-app',
      });
      trace(req, 'door-response-ready', {
        elapsedMs: 4,
        outcome: 'refused',
        callerAborted: false,
        callerProgram: 'bad-app',
      });
    }
    await audit.close();

    const raw = readEvents(await readFile(path, 'utf8')).map((ev) =>
      PublicationTraceJournalEventSchema.parse(ev),
    );
    const counts = publicationTraceCounts(raw);
    // Exact door publication total: 50 accepted + 8 refused = 58 (NOT 108!).
    expect(counts.doorTotal).toBe(58);
    expect(counts.byTopic['example.telemetry']).toBe(50);
    expect(counts.byTopic['example.denied']).toBe(8);
    expect(counts.laneTotal).toBe(50);

    const summaries = raw.filter((ev) => ev.kind === 'publication-summary');
    const refusedSummary = summaries.find((s) => s.topic === 'example.denied');
    expect(refusedSummary).toMatchObject({
      phase: 'door-response-ready',
      outcome: 'refused',
      callerProgram: 'bad-app',
      count: 8,
      fullCount: 1,
    });
    const acceptedDoorSummary = summaries.find(
      (s) => s.topic === 'example.telemetry' && s.phase === 'door-response-ready',
    );
    expect(acceptedDoorSummary).toMatchObject({
      outcome: 'accepted',
      callerProgram: 'monit',
      count: 50,
      fullCount: 3, // #1, #21, #41
    });
  } finally {
    await audit.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('live broker and agents reconcile summarized call counts 1-to-1 and keep denied, aborted, and slow calls in full', async () => {
  const root = await mkdtemp('/tmp/wire-live-summary-');
  const port = freePort();
  const ownerSocket = join(root, 'owner.sock');
  const descriptorPath = join(root, 'descriptor.json');
  const brokerAuditPath = join(root, 'broker-audit.jsonl');

  const contract = defineContract(
    { prefix: '/audit-live/1' },
    {
      fast: {
        method: 'POST',
        effect: 'read',
        path: '/fast',
        desc: 'fast read',
        input: z.object({ n: z.number().int() }),
        output: z.object({ n: z.number().int() }),
        maxJsonBodyBytes: 1024,
        timeout: 5_000,
      },
      slow: {
        method: 'POST',
        effect: 'read',
        path: '/slow',
        desc: 'slow read',
        input: z.object({ waitMs: z.number().int() }),
        output: z.object({ waited: z.boolean() }),
        maxJsonBodyBytes: 1024,
        timeout: 5_000,
      },
      mutate: {
        method: 'POST',
        effect: 'write',
        path: '/mutate',
        desc: 'ungranted write',
        input: z.object({ ok: z.boolean() }),
        output: z.object({ ok: z.boolean() }),
        maxJsonBodyBytes: 1024,
        timeout: 5_000,
      },
    },
  );
  const descriptor = serviceDescriptorFromContract(contract, {
    service: 'example.auditlive',
    revision: '1',
    maxInflight: 8,
    responseBytes: { fast: 4096, slow: 4096, mutate: 4096 },
  });
  await writeFile(descriptorPath, JSON.stringify(descriptor));

  let slowInFlight!: () => void;
  const slowEntered = new Promise<void>((resolve) => {
    slowInFlight = resolve;
  });
  let abortObservedResolve!: () => void;
  const abortObserved = new Promise<void>((resolve) => {
    abortObservedResolve = resolve;
  });
  const ownerHandler = createHandler({
    services: [
      implement(contract, {
        fast: async ({ input }) => ({ n: input.n }),
        slow: async ({ input, signal }) => {
          if (input.waitMs === 4_000) slowInFlight();
          await new Promise<void>((resolve, reject) => {
            const t = setTimeout(resolve, input.waitMs);
            signal?.addEventListener('abort', () => {
              clearTimeout(t);
              abortObservedResolve();
              reject(new Error('aborted'));
            });
          });
          return { waited: true };
        },
        mutate: async ({ input }) => ({ ok: input.ok }),
      }),
    ],
  });
  const owner = Bun.serve({
    unix: ownerSocket,
    fetch: createServiceIngress({
      descriptor,
      handler: ownerHandler,
    }),
  });
  await chmod(ownerSocket, 0o600);

  const broker = await startBroker(
    brokerConfig(
      { reader: 'r'.repeat(40), worker: 'w'.repeat(40) },
      {
        port,
        auditPath: brokerAuditPath,
        serviceGrants: [
          {
            caller: 'reader',
            target: 'worker',
            service: descriptor.service,
            scope: { kind: 'service-read' },
          },
        ],
      },
    ),
  );
  const reader = await startAgent(
    NodeConfigSchema.parse({
      brokers: [
        { id: 'primary', url: `http://127.0.0.1:${port}`, token: 'r'.repeat(40) },
      ],
      nodeId: 'reader',
      serves: false,
      agentSocket: join(root, 'reader.sock'),
    }),
  );
  const worker = await startAgent(
    NodeConfigSchema.parse({
      brokers: [
        { id: 'primary', url: `http://127.0.0.1:${port}`, token: 'w'.repeat(40) },
      ],
      nodeId: 'worker',
      serves: true,
      agentSocket: join(root, 'worker.sock'),
      services: {
        bindings: [
          {
            service: descriptor.service,
            descriptorPath,
            socketPath: ownerSocket,
            endpointPath: '/v1/service',
            maxInflight: 8,
            limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5_000 },
          },
        ],
        grants: [
          {
            caller: 'reader',
            target: 'worker',
            service: descriptor.service,
            scope: { kind: 'service-read' },
          },
        ],
      },
    }),
  );
  const wire = createWireClient({ socketPath: join(root, 'reader.sock') });
  try {
    await waitConnected(reader, worker);
    const serviceFetch = createServiceFetch(wire, {
      to: 'worker',
      baseUrl: 'http://wire.invalid',
      descriptor,
    });
    const client = createClient(contract, {
      fetch: serviceFetch,
      baseUrl: 'http://wire.invalid',
    });

    // 60 fast successes
    for (let i = 0; i < 60; i += 1) {
      expect(await client.fast({ n: i })).toEqual({ n: i });
    }
    // 5 repeated denied calls (read grant forbids write operation)
    for (let i = 0; i < 5; i += 1) {
      await expect(client.mutate({ ok: true })).rejects.toThrow();
    }
    // 1 slow success (>= 1000 ms default slow threshold)
    expect(await client.slow({ waitMs: 1_050 })).toEqual({ waited: true });
    // 1 aborted call mid-flight
    const abortController = new AbortController();
    const abortedPromise = wire.invokeService(
      {
        to: 'worker',
        service: descriptor.service,
        revision: '1',
        operation: 'slow',
        payload: JSON.stringify({ waitMs: 4_000 }),
        timeoutMs: 5_000,
      },
      { signal: abortController.signal },
    );
    await slowEntered;
    abortController.abort();
    await expect(abortedPromise).rejects.toThrow();
    await abortObserved;

    wire.close();
    await reader.stop();
    await worker.stop();
    await broker.stop();

    const readerRaw = readEvents(
      await readFile(join(root, 'reader.sock.service-audit.jsonl'), 'utf8'),
    ).map((ev) => ServiceTraceJournalEventSchema.parse(ev));
    const brokerRaw = readEvents(await readFile(brokerAuditPath, 'utf8')).map((ev) =>
      AuditRecordSchema.parse(ev),
    );
    let brokerServiceCalls = 0;
    for (const ev of brokerRaw) {
      if (ev.kind === 'service-batch') {
        for (const fact of serviceAuditRecords(ev)) {
          if (fact.phase === 'result' && fact.service === descriptor.service)
            brokerServiceCalls += 1;
        }
      } else if (
        ev.kind === 'service' &&
        ev.phase === 'result' &&
        ev.service === descriptor.service
      ) {
        brokerServiceCalls += 1;
      }
    }

    const readerCounts = serviceTraceCounts(readerRaw);
    // 60 fast + 5 denied + 1 slow + 1 aborted = 67 total calls on reader and broker.
    expect(readerCounts.callerTotal).toBe(67);
    expect(readerCounts.byService[descriptor.service]).toBe(67);
    // Broker logs result for admitted/denied/cancelled calls (fast 60 + denied 5 + slow 1 + cancelled 1 = 67).
    expect(brokerServiceCalls).toBe(67);

    const batches = readerRaw.filter((ev) => ev.kind === 'service-phase-batch');
    const summaries = readerRaw.filter((ev) => ev.kind === 'service-summary');
    // Denied, cancelled, and slow calls are ALL visible in full in the journal!
    expect(batches.some((b) => b.phases.some((p) => p.outcome === 'denied'))).toBe(true);
    expect(batches.some((b) => b.phases.some((p) => p.outcome === 'cancelled'))).toBe(
      true,
    );
    expect(
      batches.some((b) =>
        b.phases.some((p) => p.phase === 'door-terminal' && p.elapsedMs >= 1_000),
      ),
    ).toBe(true);
    // Fast successes and repeated denied calls were summarized with kernel-observed callerProgram!
    const fastSummary = summaries.find(
      (s) =>
        s.service === descriptor.service &&
        s.operation === 'fast' &&
        s.outcome === 'received',
    );
    expect(fastSummary).toMatchObject({ count: 60, fullCount: 2 });
    expect(typeof fastSummary?.callerProgram).toBe('string');
    const deniedSummary = summaries.find(
      (s) =>
        s.service === descriptor.service &&
        s.operation === 'mutate' &&
        s.outcome === 'denied',
    );
    expect(deniedSummary).toMatchObject({
      count: 5,
      fullCount: 1,
      permanence: 'permanent',
    });
  } finally {
    wire.close();
    await reader.stop();
    await worker.stop();
    await broker.stop();
    owner.stop(true);
    await rm(root, { recursive: true, force: true });
  }
}, 20_000);

test('serviceTrace preserves every sequential, concurrent, and denied call even when callers reuse one traceId, while deduplicating post-disconnect echoes and auto-flushing windows', async () => {
  const ok = {
    status: 'response' as const,
    delivery: 'received' as const,
    httpStatus: 200,
    payload: '{}',
  };
  const prog = {
    pid: 1,
    uid: 1,
    pidVersion: null,
    executable: '/usr/bin/prog',
    name: 'prog',
  };
  const makeRig = (opts = {}) => {
    const out: unknown[] = [];
    let batcher: { flush(): void; pendingCount(): number } | undefined;
    const audit: Audit = {
      closed: false,
      write: (record) => {
        out.push({ ...record, ts: new Date().toISOString() });
      },
      registerBatcher: (b) => {
        batcher = b;
      },
      flush: async () => {
        batcher?.flush();
      },
      close: async () => {
        batcher?.flush();
      },
      status: () => ({
        dropped: 0,
        writeFailures: 0,
        queued: batcher?.pendingCount() ?? 0,
        lastFailure: null,
        journal: {
          path: '',
          bytes: 0,
          generations: 0,
          maxBytes: 0,
          keep: 0,
          totalBytes: 0,
          rotations: 0,
          compressionFailures: 0,
        },
      }),
    };
    const trace = serviceTrace(audit, 'reader', opts);
    return {
      trace,
      out,
      flush: () => batcher?.flush(),
      events: () => out.map((ev) => ServiceTraceJournalEventSchema.parse(ev)),
    };
  };
  const route = (traceId: string, operation = 'ping') => ({
    traceId,
    id: crypto.randomUUID(),
    to: 'worker',
    service: 'example.echo',
    operation,
    callerProcess: prog,
  });
  const begin = (
    trace: ReturnType<typeof serviceTrace>,
    call: ReturnType<typeof route>,
  ) => {
    trace({ traceId: call.traceId, callerProcess: call.callerProcess }, 'door-entry', 0);
    trace(call, 'door-parsed', 1);
    trace(call, 'lane-dispatch', 2);
  };
  const end = (
    trace: ReturnType<typeof serviceTrace>,
    call: ReturnType<typeof route>,
    outcome: typeof ok | ReturnType<typeof serviceFailure>,
    ms = 5,
  ) => {
    trace(call, 'lane-result', ms, outcome);
    trace(call, 'door-result', ms, outcome);
    trace(call, 'door-terminal', ms, outcome);
  };

  // 20 sequential calls under the same traceId must all be counted.
  {
    const rig = makeRig();
    const shared = crypto.randomUUID();
    for (let i = 0; i < 20; i += 1) {
      const c = route(shared);
      begin(rig.trace, c);
      end(rig.trace, c, ok);
    }
    rig.flush();
    expect(serviceTraceCounts(rig.events()).callerTotal).toBe(20);
  }

  // 2 concurrent calls under the same traceId: both counted and the second's denial visible.
  {
    const rig = makeRig();
    const shared = crypto.randomUUID();
    const a = route(shared, 'ping');
    const b = route(shared, 'other');
    begin(rig.trace, a);
    begin(rig.trace, b);
    end(rig.trace, a, ok);
    end(rig.trace, b, serviceFailure('denied'));
    rig.flush();
    const events = rig.events();
    expect(serviceTraceCounts(events).callerTotal).toBe(2);
    expect(JSON.stringify(events)).toContain('denied');
  }

  // A denied call following an ordinary call with the same traceId must remain visible.
  {
    const rig = makeRig();
    const shared = crypto.randomUUID();
    const a = route(shared, 'ping');
    begin(rig.trace, a);
    end(rig.trace, a, ok);
    const b = route(shared, 'secret');
    begin(rig.trace, b);
    end(rig.trace, b, serviceFailure('denied'));
    rig.flush();
    const events = rig.events();
    expect(serviceTraceCounts(events).callerTotal).toBe(2);
    expect(JSON.stringify(events)).toContain('denied');
  }

  // Disconnect: late lane-result and door-result after door-terminal are not counted twice.
  {
    const rig = makeRig();
    const c = route(crypto.randomUUID());
    begin(rig.trace, c);
    rig.trace(c, 'door-terminal', 3, serviceFailure('cancelled'));
    rig.trace(c, 'lane-result', 4, serviceFailure('cancelled'));
    rig.trace(c, 'door-result', 4, serviceFailure('cancelled'));
    rig.flush();
    expect(serviceTraceCounts(rig.events()).callerTotal).toBe(1);
  }

  // 1000 refusals across 1000 distinct operations bound memory via overflow without losing counts.
  {
    const rig = makeRig();
    for (let i = 0; i < 1_000; i += 1) {
      const c = route(crypto.randomUUID(), `op${i}`);
      begin(rig.trace, c);
      end(rig.trace, c, serviceFailure('denied'));
    }
    rig.flush();
    const events = rig.events();
    expect(serviceTraceCounts(events).callerTotal).toBe(1_000);
    expect(
      events.filter((ev) => ev.kind === 'service-summary' && ev.overflow === true),
    ).toHaveLength(1);
  }

  // Summary window closes automatically on its timer without new traffic.
  {
    const rig = makeRig({ summaryWindowMs: 120 });
    for (let i = 0; i < 100; i += 1) {
      const c = route(crypto.randomUUID());
      begin(rig.trace, c);
      end(rig.trace, c, ok);
    }
    const deadline = performance.now() + 2_000;
    while (performance.now() < deadline) {
      if (serviceTraceCounts(rig.events()).callerTotal === 100) break;
      await Bun.sleep(20);
    }
    expect(serviceTraceCounts(rig.events()).callerTotal).toBe(100);
  }
});

test('live broker and agents never hide sequential or concurrent calls that reuse one caller-supplied traceId', async () => {
  const root = await mkdtemp('/tmp/wire-live-sametrace-');
  const port = freePort();
  const ownerSocket = join(root, 'owner.sock');
  const descriptorPath = join(root, 'descriptor.json');
  const brokerAuditPath = join(root, 'broker-audit.jsonl');

  const contract = defineContract(
    { prefix: '/same-trace/1' },
    {
      fast: {
        method: 'POST',
        effect: 'read',
        path: '/fast',
        desc: 'fast read',
        input: z.object({ n: z.number().int() }),
        output: z.object({ n: z.number().int() }),
        maxJsonBodyBytes: 1024,
        timeout: 5_000,
      },
      mutate: {
        method: 'POST',
        effect: 'write',
        path: '/mutate',
        desc: 'ungranted write',
        input: z.object({ ok: z.boolean() }),
        output: z.object({ ok: z.boolean() }),
        maxJsonBodyBytes: 1024,
        timeout: 5_000,
      },
    },
  );
  const descriptor = serviceDescriptorFromContract(contract, {
    service: 'example.sametrace',
    revision: '1',
    maxInflight: 8,
    responseBytes: { fast: 4096, mutate: 4096 },
  });
  await writeFile(descriptorPath, JSON.stringify(descriptor));

  const ownerHandler = createHandler({
    services: [
      implement(contract, {
        fast: async ({ input }) => ({ n: input.n }),
        mutate: async ({ input }) => ({ ok: input.ok }),
      }),
    ],
  });
  const owner = Bun.serve({
    unix: ownerSocket,
    fetch: createServiceIngress({
      descriptor,
      handler: ownerHandler,
    }),
  });
  await chmod(ownerSocket, 0o600);

  const broker = await startBroker(
    brokerConfig(
      { reader: 'r'.repeat(40), worker: 'w'.repeat(40) },
      {
        port,
        auditPath: brokerAuditPath,
        serviceGrants: [
          {
            caller: 'reader',
            target: 'worker',
            service: descriptor.service,
            scope: { kind: 'service-read' },
          },
        ],
      },
    ),
  );
  const reader = await startAgent(
    NodeConfigSchema.parse({
      brokers: [
        { id: 'primary', url: `http://127.0.0.1:${port}`, token: 'r'.repeat(40) },
      ],
      nodeId: 'reader',
      serves: false,
      agentSocket: join(root, 'reader.sock'),
    }),
  );
  const worker = await startAgent(
    NodeConfigSchema.parse({
      brokers: [
        { id: 'primary', url: `http://127.0.0.1:${port}`, token: 'w'.repeat(40) },
      ],
      nodeId: 'worker',
      serves: true,
      agentSocket: join(root, 'worker.sock'),
      services: {
        bindings: [
          {
            service: descriptor.service,
            descriptorPath,
            socketPath: ownerSocket,
            endpointPath: '/v1/service',
            maxInflight: 8,
            limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 5_000 },
          },
        ],
        grants: [
          {
            caller: 'reader',
            target: 'worker',
            service: descriptor.service,
            scope: { kind: 'service-read' },
          },
        ],
      },
    }),
  );
  const wire = createWireClient({ socketPath: join(root, 'reader.sock') });
  try {
    await waitConnected(reader, worker);
    const shared = crypto.randomUUID();
    const invoke = (operation: string, payload: unknown) =>
      wire
        .invokeService({
          to: 'worker',
          service: descriptor.service,
          revision: '1',
          operation,
          payload: JSON.stringify(payload),
          timeoutMs: 5_000,
          traceId: shared,
        })
        .catch((error: unknown) => error);

    // 10 sequential reads + 1 denied write under the exact same caller-supplied traceId.
    for (let i = 0; i < 10; i += 1) await invoke('fast', { n: i });
    await invoke('mutate', { ok: true });
    // 2 concurrent calls (1 read + 1 denied write) under that same traceId.
    await Promise.all([invoke('fast', { n: 99 }), invoke('mutate', { ok: false })]);

    wire.close();
    await reader.stop();
    await worker.stop();
    await broker.stop();

    const readerRaw = readEvents(
      await readFile(join(root, 'reader.sock.service-audit.jsonl'), 'utf8'),
    ).map((ev) => ServiceTraceJournalEventSchema.parse(ev));
    const brokerRaw = readEvents(await readFile(brokerAuditPath, 'utf8')).map((ev) =>
      AuditRecordSchema.parse(ev),
    );
    let brokerServiceCalls = 0;
    for (const ev of brokerRaw) {
      if (ev.kind === 'service-batch') {
        for (const fact of serviceAuditRecords(ev)) {
          if (fact.phase === 'result' && fact.service === descriptor.service)
            brokerServiceCalls += 1;
        }
      } else if (
        ev.kind === 'service' &&
        ev.phase === 'result' &&
        ev.service === descriptor.service
      ) {
        brokerServiceCalls += 1;
      }
    }

    const readerCounts = serviceTraceCounts(readerRaw);
    expect(brokerServiceCalls).toBe(13);
    expect(readerCounts.callerTotal).toBe(brokerServiceCalls);
    expect(readerCounts.byService[descriptor.service]).toBe(brokerServiceCalls);
    const batches = readerRaw.filter((ev) => ev.kind === 'service-phase-batch');
    expect(batches.some((b) => b.phases.some((p) => p.outcome === 'denied'))).toBe(true);
  } finally {
    wire.close();
    await reader.stop();
    await worker.stop();
    await broker.stop();
    owner.stop(true);
    await rm(root, { recursive: true, force: true });
  }
}, 20_000);
