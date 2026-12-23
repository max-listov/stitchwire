import { z } from 'zod';
import { NodeIdSchema, nowIso } from '../../../contracts/src/protocol/identity.ts';
import {
  ServiceIdSchema,
  ServiceOperationIdSchema,
  type ServiceOutcome,
  type ServiceRoute,
} from '../../../contracts/src/service/contracts.ts';
import {
  ServiceCancellationOriginSchema,
  type ServicePhase,
  ServicePhaseSchema,
} from '../../../contracts/src/service/diagnostics.ts';
import type { Audit } from '../broker/audit.ts';

/** Maximum phase entries packed into one `service-phase-batch` journal frame. */
const MAX_SERVICE_PHASE_BATCH_ROWS = 32;

/**
 * Maximum time an incomplete trace batch stays buffered before flushing on its own.
 * Completed and failed calls flush synchronously on their terminal phase; this unreferenced timer
 * only bounds memory latency for slow or abandoned in-flight traces.
 */
const SERVICE_PHASE_FLUSH_MS = 1_000;

/**
 * Ceiling on concurrently buffered traces in memory so abandoned calls cannot grow memory
 * without bound; inserting past this ceiling flushes the oldest trace immediately.
 */
const MAX_PENDING_SERVICE_TRACES = 4_096;

/** Envelope headroom reserved when checking batch size against the journal's file/event byte ceiling. */
const AUDIT_FRAME_HEADROOM_BYTES = 512;

/** Default per-event byte ceiling matching the diagnostic journal when an audit omits `maxFileBytes`. */
const DEFAULT_MAX_BATCH_BYTES = 256 * 1024;

export const ServiceTraceSchema = z.strictObject({
  kind: z.literal('service-phase'),
  node: NodeIdSchema,
  traceId: z.uuid(),
  requestId: z.uuid().optional(),
  target: NodeIdSchema.optional(),
  service: ServiceIdSchema.optional(),
  operation: ServiceOperationIdSchema.optional(),
  phase: z.enum([
    'door-entry',
    'door-parsed',
    'door-terminal',
    'door-result',
    'lane-dispatch',
    'lane-result',
    ...ServicePhaseSchema.shape.phase.options,
  ]),
  elapsedMs: z.number().nonnegative(),
  outcome: z.string().max(32).optional(),
  cancellationOrigin: ServiceCancellationOriginSchema.optional(),
});
type ServiceTrace = z.infer<typeof ServiceTraceSchema>;

const ServicePhaseBatchRowSchema = z.strictObject({
  phase: ServiceTraceSchema.shape.phase,
  elapsedMs: z.number().nonnegative(),
  ts: z.iso.datetime(),
  requestId: z.uuid().optional(),
  target: NodeIdSchema.optional(),
  service: ServiceIdSchema.optional(),
  operation: ServiceOperationIdSchema.optional(),
  outcome: z.string().max(32).optional(),
  cancellationOrigin: ServiceCancellationOriginSchema.optional(),
});
type ServicePhaseBatchRow = z.infer<typeof ServicePhaseBatchRowSchema>;

/** Lossless per-trace batch of service phases sharing node/trace identity (and target route metadata when uniform). */
export const ServicePhaseBatchSchema = z.strictObject({
  kind: z.literal('service-phase-batch'),
  node: NodeIdSchema,
  traceId: z.uuid(),
  requestId: z.uuid().optional(),
  target: NodeIdSchema.optional(),
  service: ServiceIdSchema.optional(),
  operation: ServiceOperationIdSchema.optional(),
  phases: z.array(ServicePhaseBatchRowSchema).min(1).max(MAX_SERVICE_PHASE_BATCH_ROWS),
});

export const ServiceTraceRecordSchema = ServiceTraceSchema.extend({
  ts: z.iso.datetime(),
});
export type ServiceTraceRecord = z.infer<typeof ServiceTraceRecordSchema>;

export const ServicePhaseBatchRecordSchema = ServicePhaseBatchSchema.extend({
  ts: z.iso.datetime(),
});

export const ServiceTraceJournalEventSchema = z.discriminatedUnion('kind', [
  ServiceTraceRecordSchema,
  ServicePhaseBatchRecordSchema,
]);

/** Normalize both single `service-phase` and batched `service-phase-batch` journal records into flat per-phase entries. */
export function serviceTraceRecords(records: readonly unknown[]): ServiceTraceRecord[] {
  const expanded: ServiceTraceRecord[] = [];
  for (const raw of records) {
    const entry = ServiceTraceJournalEventSchema.parse(raw);
    if (entry.kind === 'service-phase') {
      expanded.push(entry);
      continue;
    }
    for (const row of entry.phases) {
      const requestId = row.requestId ?? entry.requestId;
      const target = row.target ?? entry.target;
      const service = row.service ?? entry.service;
      const operation = row.operation ?? entry.operation;
      expanded.push({
        kind: 'service-phase',
        node: entry.node,
        traceId: entry.traceId,
        ...(requestId === undefined ? {} : { requestId }),
        ...(target === undefined ? {} : { target }),
        ...(service === undefined ? {} : { service }),
        ...(operation === undefined ? {} : { operation }),
        phase: row.phase,
        elapsedMs: row.elapsedMs,
        ...(row.outcome === undefined ? {} : { outcome: row.outcome }),
        ...(row.cancellationOrigin === undefined
          ? {}
          : { cancellationOrigin: row.cancellationOrigin }),
        ts: row.ts,
      });
    }
  }
  return expanded;
}

export type TraceService = (
  call: {
    traceId?: string;
    id?: string;
    to?: string;
    service?: string;
    operation?: string;
  },
  phase: ServiceTrace['phase'],
  elapsedMs: number,
  outcome?: ServiceOutcome,
) => void;

const TARGET_SERVICE_PHASES = new Set<ServiceTrace['phase']>(
  ServicePhaseSchema.shape.phase.options,
);

type PendingServiceBatch = {
  node: string;
  traceId: string;
  requestId?: string;
  target?: string;
  service?: string;
  operation?: string;
  hasDoorEntry: boolean;
  startedAt: number;
  estimatedBytes: number;
  phases: ServicePhaseBatchRow[];
};

function estimateBatchHeaderBytes(batch: {
  node: string;
  traceId: string;
  requestId?: string;
  target?: string;
  service?: string;
  operation?: string;
}): number {
  return (
    140 +
    batch.node.length +
    batch.traceId.length +
    (batch.requestId === undefined ? 0 : 16 + batch.requestId.length) +
    (batch.target === undefined ? 0 : 13 + batch.target.length) +
    (batch.service === undefined ? 0 : 14 + batch.service.length) +
    (batch.operation === undefined ? 0 : 16 + batch.operation.length)
  );
}

function estimateBatchRowBytes(row: ServicePhaseBatchRow): number {
  return (
    110 +
    row.phase.length +
    (row.requestId === undefined ? 0 : 16 + row.requestId.length) +
    (row.target === undefined ? 0 : 13 + row.target.length) +
    (row.service === undefined ? 0 : 14 + row.service.length) +
    (row.operation === undefined ? 0 : 16 + row.operation.length) +
    (row.outcome === undefined ? 0 : 14 + row.outcome.length) +
    (row.cancellationOrigin === undefined ? 0 : 25 + row.cancellationOrigin.length)
  );
}

function toSingleServiceTrace(
  batch: PendingServiceBatch,
  row: ServicePhaseBatchRow,
): ServiceTrace {
  const requestId = row.requestId ?? batch.requestId;
  const target = row.target ?? batch.target;
  const service = row.service ?? batch.service;
  const operation = row.operation ?? batch.operation;
  return {
    kind: 'service-phase',
    node: batch.node,
    traceId: batch.traceId,
    ...(requestId === undefined ? {} : { requestId }),
    ...(target === undefined ? {} : { target }),
    ...(service === undefined ? {} : { service }),
    ...(operation === undefined ? {} : { operation }),
    phase: row.phase,
    elapsedMs: row.elapsedMs,
    ...(row.outcome === undefined ? {} : { outcome: row.outcome }),
    ...(row.cancellationOrigin === undefined
      ? {}
      : { cancellationOrigin: row.cancellationOrigin }),
  };
}

/** No spreads from calls, outcomes or headers: only fixed metadata crosses the journal boundary. */
export function serviceTrace(audit: Audit, node: string): TraceService {
  // Tiny queue ceilings (<= 2) exist specifically to assert per-record drop/refusal bounds;
  // bypass batching so those ceilings remain directly observable rather than masked by compaction.
  const bypassBatching = audit.queueLimit !== undefined && audit.queueLimit <= 2;
  const maxBatchBytes = Math.max(
    256,
    Math.min(DEFAULT_MAX_BATCH_BYTES, audit.maxFileBytes ?? DEFAULT_MAX_BATCH_BYTES) -
      AUDIT_FRAME_HEADROOM_BYTES,
  );
  /** In-flight traces awaiting their terminal phase, bounded by `MAX_PENDING_SERVICE_TRACES`. */
  const pending = new Map<string, PendingServiceBatch>();
  let pendingPhases = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const clearFlushTimer = (): void => {
    if (timer === undefined) return;
    clearTimeout(timer);
    timer = undefined;
  };

  const emitBatch = (batch: PendingServiceBatch): void => {
    if (batch.phases.length === 1) {
      const only = batch.phases[0];
      if (only !== undefined) audit.write(toSingleServiceTrace(batch, only));
      return;
    }
    audit.write({
      kind: 'service-phase-batch',
      node: batch.node,
      traceId: batch.traceId,
      ...(batch.requestId === undefined ? {} : { requestId: batch.requestId }),
      ...(batch.target === undefined ? {} : { target: batch.target }),
      ...(batch.service === undefined ? {} : { service: batch.service }),
      ...(batch.operation === undefined ? {} : { operation: batch.operation }),
      phases: batch.phases,
    });
  };

  const flushKey = (key: string): void => {
    const batch = pending.get(key);
    if (batch === undefined) return;
    pending.delete(key);
    pendingPhases -= batch.phases.length;
    emitBatch(batch);
  };

  /**
   * One shared unref'd safety sweep flushes abandoned traces after `SERVICE_PHASE_FLUSH_MS` without
   * arming and clearing a timer on every sequential RPC (`pending` bouncing 0 -> 1 -> 0).
   */
  const scheduleSweep = (delayMs = SERVICE_PHASE_FLUSH_MS): void => {
    if (timer !== undefined) return;
    timer = setTimeout(() => {
      timer = undefined;
      if (pending.size === 0) return;
      const now = performance.now();
      let oldestRemaining = Number.POSITIVE_INFINITY;
      for (const [key, batch] of [...pending.entries()]) {
        if (now - batch.startedAt >= SERVICE_PHASE_FLUSH_MS) flushKey(key);
        else if (batch.startedAt < oldestRemaining) oldestRemaining = batch.startedAt;
      }
      if (pending.size > 0 && Number.isFinite(oldestRemaining)) {
        scheduleSweep(
          Math.max(1, Math.ceil(SERVICE_PHASE_FLUSH_MS - (now - oldestRemaining))),
        );
      }
    }, delayMs);
    timer.unref();
  };

  const flushAll = (): void => {
    clearFlushTimer();
    if (pending.size === 0) return;
    const batches = [...pending.values()];
    pending.clear();
    pendingPhases = 0;
    for (const batch of batches) emitBatch(batch);
  };

  if (!bypassBatching) {
    audit.registerBatcher?.({
      flush: flushAll,
      pendingCount: () => pendingPhases,
    });
  }

  return (call, phase, elapsedMs, outcome) => {
    if (call.traceId === undefined) return;
    const outcomeCode =
      outcome === undefined
        ? undefined
        : outcome.status === 'failure'
          ? outcome.code
          : 'received';
    const cancellationOrigin =
      outcome?.status === 'failure' && outcome.cancellationOrigin !== undefined
        ? outcome.cancellationOrigin
        : undefined;
    if (bypassBatching || audit.closed === true) {
      audit.write({
        kind: 'service-phase',
        node,
        traceId: call.traceId,
        ...(call.id === undefined ? {} : { requestId: call.id }),
        ...(call.to === undefined ? {} : { target: call.to }),
        ...(call.service === undefined ? {} : { service: call.service }),
        ...(call.operation === undefined ? {} : { operation: call.operation }),
        phase,
        elapsedMs,
        ...(outcomeCode === undefined ? {} : { outcome: outcomeCode }),
        ...(cancellationOrigin === undefined ? {} : { cancellationOrigin }),
      });
      return;
    }

    const isTarget = TARGET_SERVICE_PHASES.has(phase);
    const key = isTarget
      ? `target:${call.traceId}:${call.id ?? ''}`
      : `caller:${call.traceId}`;
    const row: ServicePhaseBatchRow = {
      phase,
      elapsedMs,
      ts: nowIso(),
      ...(!isTarget && call.id !== undefined ? { requestId: call.id } : {}),
      ...(!isTarget && call.to !== undefined ? { target: call.to } : {}),
      ...(!isTarget && call.service !== undefined ? { service: call.service } : {}),
      ...(!isTarget && call.operation !== undefined ? { operation: call.operation } : {}),
      ...(outcomeCode === undefined ? {} : { outcome: outcomeCode }),
      ...(cancellationOrigin === undefined ? {} : { cancellationOrigin }),
    };
    const rowBytes = estimateBatchRowBytes(row);

    let batch = pending.get(key);
    if (
      batch !== undefined &&
      isTarget &&
      (batch.target !== call.to ||
        batch.service !== call.service ||
        batch.operation !== call.operation)
    ) {
      flushKey(key);
      batch = undefined;
    }
    if (
      batch !== undefined &&
      (batch.phases.length >= MAX_SERVICE_PHASE_BATCH_ROWS ||
        batch.estimatedBytes + rowBytes + 1 > maxBatchBytes)
    ) {
      flushKey(key);
      batch = undefined;
    }
    if (batch === undefined) {
      if (pending.size >= MAX_PENDING_SERVICE_TRACES) {
        const oldestKey = pending.keys().next().value;
        if (oldestKey !== undefined) flushKey(oldestKey);
      }
      batch = {
        node,
        traceId: call.traceId,
        ...(isTarget && call.id !== undefined ? { requestId: call.id } : {}),
        ...(isTarget && call.to !== undefined ? { target: call.to } : {}),
        ...(isTarget && call.service !== undefined ? { service: call.service } : {}),
        ...(isTarget && call.operation !== undefined
          ? { operation: call.operation }
          : {}),
        hasDoorEntry: phase === 'door-entry',
        startedAt: performance.now(),
        estimatedBytes: 0,
        phases: [],
      };
      batch.estimatedBytes = estimateBatchHeaderBytes(batch);
      pending.set(key, batch);
    }

    batch.phases.push(row);
    batch.estimatedBytes += rowBytes + 1;
    pendingPhases += 1;
    if (phase === 'door-entry') batch.hasDoorEntry = true;

    const isFailure = outcome?.status === 'failure';
    const shouldFlush =
      phase === 'terminal' ||
      phase === 'door-terminal' ||
      isFailure ||
      ((phase === 'door-result' || phase === 'lane-result') && !batch.hasDoorEntry) ||
      batch.phases.length >= MAX_SERVICE_PHASE_BATCH_ROWS ||
      batch.estimatedBytes >= maxBatchBytes;

    if (shouldFlush) {
      flushKey(key);
    } else {
      scheduleSweep();
    }
  };
}

/** One bounded array per admitted unary invocation, released with the invocation. */
export class TargetServiceTrace {
  private readonly start = performance.now();
  private readonly phases: ServicePhase[] = [];
  constructor(
    private readonly call: ServiceRoute,
    private readonly write?: TraceService,
  ) {}
  mark(phase: ServicePhase['phase'], outcome?: ServiceOutcome): void {
    const elapsedMs = performance.now() - this.start;
    if (this.phases.length < 16) this.phases.push({ phase, elapsedMs });
    this.write?.(this.call, phase, elapsedMs, outcome);
  }
  finish(outcome: ServiceOutcome): ServiceOutcome {
    this.mark('terminal', outcome);
    return {
      ...outcome,
      diagnostics: {
        traceId: this.call.traceId ?? this.call.id,
        requestId: this.call.id,
        phases: [...this.phases],
      },
    };
  }
}
