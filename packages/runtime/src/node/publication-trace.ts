import { z } from 'zod';
import { RealtimeRequestPhaseSchema, type RealtimeRequestPhaseHook } from 'stitchkit';
import type { LocalEventPublish } from '../../../contracts/src/door/requests.ts';
import { NodeIdSchema, nowIso } from '../../../contracts/src/protocol/identity.ts';
import { TopicNameSchema } from '../../../contracts/src/protocol/event.ts';
import type { Audit } from '../broker/audit.ts';

/** Maximum phase entries packed into one `publication-phase-batch` journal frame. */
export const MAX_PUBLICATION_PHASE_BATCH_ROWS = 32;

/**
 * Maximum time an incomplete publication trace batch stays buffered before flushing on its own.
 * Completed and failed publications flush synchronously on their terminal phase; this unreferenced
 * timer only bounds memory latency for slow or abandoned in-flight publications.
 */
const PUBLICATION_PHASE_FLUSH_MS = 1_000;

/**
 * Ceiling on concurrently buffered publication traces in memory so abandoned publications cannot
 * grow memory without bound; inserting past this ceiling flushes the oldest trace immediately.
 */
const MAX_PENDING_PUBLICATION_TRACES = 4_096;

/** Envelope headroom reserved when checking batch size against the journal's file/event byte ceiling. */
const AUDIT_FRAME_HEADROOM_BYTES = 512;

/** Default per-event byte ceiling matching the diagnostic journal when an audit omits `maxFileBytes`. */
const DEFAULT_MAX_BATCH_BYTES = 256 * 1024;

export const PublicationTraceSchema = z
  .object({
    kind: z.literal('publication-phase'),
    producer: NodeIdSchema,
    topic: TopicNameSchema,
    bootId: z.uuid(),
    seq: z.number().int().nonnegative(),
    phase: z.union([
      z.enum(['door-received', 'lane-dispatch', 'lane-result', 'door-response-ready']),
      RealtimeRequestPhaseSchema,
    ]),
    requestId: z.string().min(1).max(128).optional(),
    lane: z.string().max(128).nullable(),
    elapsedMs: z.number().nonnegative(),
    outcome: z.enum(['pending', 'accepted', 'refused', 'failed']),
    callerAborted: z.boolean(),
  })
  .strict();
type PublicationTrace = z.infer<typeof PublicationTraceSchema>;

const PublicationPhaseBatchRowSchema = z
  .object({
    phase: PublicationTraceSchema.shape.phase,
    requestId: PublicationTraceSchema.shape.requestId,
    lane: PublicationTraceSchema.shape.lane,
    elapsedMs: PublicationTraceSchema.shape.elapsedMs,
    outcome: PublicationTraceSchema.shape.outcome,
    callerAborted: PublicationTraceSchema.shape.callerAborted,
    ts: z.iso.datetime(),
  })
  .strict();
type PublicationPhaseBatchRow = z.infer<typeof PublicationPhaseBatchRowSchema>;

/** Lossless per-publication batch of phases sharing the immutable `(producer, topic, bootId, seq)` tuple. */
export const PublicationPhaseBatchSchema = z
  .object({
    kind: z.literal('publication-phase-batch'),
    producer: NodeIdSchema,
    topic: TopicNameSchema,
    bootId: z.uuid(),
    seq: z.number().int().nonnegative(),
    phases: z.array(PublicationPhaseBatchRowSchema).min(1).max(MAX_PUBLICATION_PHASE_BATCH_ROWS),
  })
  .strict();
export type PublicationPhaseBatch = z.infer<typeof PublicationPhaseBatchSchema>;

export const PublicationTraceRecordSchema = PublicationTraceSchema.extend({
  ts: z.iso.datetime(),
});
export type PublicationTraceRecord = z.infer<typeof PublicationTraceRecordSchema>;

export const PublicationPhaseBatchRecordSchema = PublicationPhaseBatchSchema.extend({
  ts: z.iso.datetime(),
});
export type PublicationPhaseBatchRecord = z.infer<typeof PublicationPhaseBatchRecordSchema>;

export const PublicationTraceJournalEventSchema = z.discriminatedUnion('kind', [
  PublicationTraceRecordSchema,
  PublicationPhaseBatchRecordSchema,
]);

/** Normalize both single `publication-phase` and batched `publication-phase-batch` journal records into flat per-phase entries. */
export function publicationTraceRecords(records: readonly unknown[]): PublicationTraceRecord[] {
  const expanded: PublicationTraceRecord[] = [];
  for (const raw of records) {
    const entry = PublicationTraceJournalEventSchema.parse(raw);
    if (entry.kind === 'publication-phase') {
      expanded.push(entry);
      continue;
    }
    for (const row of entry.phases) {
      expanded.push({
        kind: 'publication-phase',
        producer: entry.producer,
        topic: entry.topic,
        bootId: entry.bootId,
        seq: entry.seq,
        phase: row.phase,
        ...(row.requestId === undefined ? {} : { requestId: row.requestId }),
        lane: row.lane,
        elapsedMs: row.elapsedMs,
        outcome: row.outcome,
        callerAborted: row.callerAborted,
        ts: row.ts,
      });
    }
  }
  return expanded;
}

export type TracePublication = (
  request: Pick<LocalEventPublish, 'topic' | 'bootId' | 'seq'>,
  phase: PublicationTrace['phase'],
  fields: Pick<PublicationTrace, 'elapsedMs'> &
    Partial<Pick<PublicationTrace, 'lane' | 'outcome' | 'callerAborted' | 'requestId'>>,
) => void;

type PendingPublicationBatch = {
  producer: string;
  topic: string;
  bootId: string;
  seq: number;
  hasDoorReceived: boolean;
  startedAt: number;
  estimatedBytes: number;
  phases: PublicationPhaseBatchRow[];
};

function estimatePublicationHeaderBytes(
  producer: string,
  topic: string,
  bootId: string,
  seq: number,
): number {
  return 160 + producer.length + topic.length + bootId.length + String(seq).length;
}

function estimatePublicationRowBytes(row: PublicationPhaseBatchRow): number {
  return (
    140 +
    row.phase.length +
    (row.lane === null ? 4 : row.lane.length) +
    (row.requestId === undefined ? 0 : 16 + row.requestId.length)
  );
}

/** Exact projection, never request spread: payload, cursor, headers and credentials stay out. */
export function publicationTrace(audit: Audit, producer: string): TracePublication {
  // Tiny queue ceilings (<= 2) exist specifically to assert per-record drop/refusal bounds;
  // bypass batching so those ceilings remain directly observable rather than masked by compaction.
  const bypassBatching = audit.queueLimit !== undefined && audit.queueLimit <= 2;
  const maxBatchBytes = Math.max(
    256,
    Math.min(DEFAULT_MAX_BATCH_BYTES, audit.maxFileBytes ?? DEFAULT_MAX_BATCH_BYTES) -
      AUDIT_FRAME_HEADROOM_BYTES,
  );
  /** In-flight publication traces awaiting completion, bounded by `MAX_PENDING_PUBLICATION_TRACES`. */
  const pending = new Map<string, PendingPublicationBatch>();
  let pendingPhases = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const clearFlushTimer = (): void => {
    if (timer === undefined) return;
    clearTimeout(timer);
    timer = undefined;
  };

  const emitBatch = (batch: PendingPublicationBatch): void => {
    if (batch.phases.length === 1) {
      const only = batch.phases[0];
      if (only !== undefined) {
        audit.write({
          kind: 'publication-phase',
          producer: batch.producer,
          topic: batch.topic,
          bootId: batch.bootId,
          seq: batch.seq,
          phase: only.phase,
          ...(only.requestId === undefined ? {} : { requestId: only.requestId }),
          lane: only.lane,
          elapsedMs: only.elapsedMs,
          outcome: only.outcome,
          callerAborted: only.callerAborted,
        });
      }
      return;
    }
    audit.write({
      kind: 'publication-phase-batch',
      producer: batch.producer,
      topic: batch.topic,
      bootId: batch.bootId,
      seq: batch.seq,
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
   * One shared unref'd safety sweep flushes abandoned publication traces after
   * `PUBLICATION_PHASE_FLUSH_MS` without arming and clearing a timer on every sequential publish.
   */
  const scheduleSweep = (delayMs = PUBLICATION_PHASE_FLUSH_MS): void => {
    if (timer !== undefined) return;
    timer = setTimeout(() => {
      timer = undefined;
      if (pending.size === 0) return;
      const now = performance.now();
      let oldestRemaining = Number.POSITIVE_INFINITY;
      for (const [key, batch] of [...pending.entries()]) {
        if (now - batch.startedAt >= PUBLICATION_PHASE_FLUSH_MS) flushKey(key);
        else if (batch.startedAt < oldestRemaining) oldestRemaining = batch.startedAt;
      }
      if (pending.size > 0 && Number.isFinite(oldestRemaining)) {
        scheduleSweep(Math.max(1, Math.ceil(PUBLICATION_PHASE_FLUSH_MS - (now - oldestRemaining))));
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

  return (request, phase, fields) => {
    const lane = fields.lane ?? null;
    // Required, not defaulted. Every call site already measures — `door-received` passes a
    // truthful 0 because that is where measurement starts — so the fallback never ran. What it
    // did instead is describe the system wrongly: a reader sees "an unmeasured phase is
    // recorded as instant", and would be right to distrust every 0 in the journal. An
    // unreachable default is not harmless; it is a false statement about what the data means.
    const elapsedMs = fields.elapsedMs;
    const outcome = fields.outcome ?? 'pending';
    const callerAborted = fields.callerAborted ?? false;

    if (bypassBatching || audit.closed === true) {
      audit.write({
        kind: 'publication-phase',
        producer,
        topic: request.topic,
        bootId: request.bootId,
        seq: request.seq,
        phase,
        ...(fields.requestId === undefined ? {} : { requestId: fields.requestId }),
        lane,
        elapsedMs,
        outcome,
        callerAborted,
      });
      return;
    }

    const key = `${request.topic}\0${request.bootId}\0${request.seq}`;
    const row: PublicationPhaseBatchRow = {
      phase,
      ...(fields.requestId === undefined ? {} : { requestId: fields.requestId }),
      lane,
      elapsedMs,
      outcome,
      callerAborted,
      ts: nowIso(),
    };
    const rowBytes = estimatePublicationRowBytes(row);

    let batch = pending.get(key);
    if (
      batch !== undefined &&
      (batch.phases.length >= MAX_PUBLICATION_PHASE_BATCH_ROWS ||
        batch.estimatedBytes + rowBytes + 1 > maxBatchBytes)
    ) {
      flushKey(key);
      batch = undefined;
    }
    if (batch === undefined) {
      if (pending.size >= MAX_PENDING_PUBLICATION_TRACES) {
        const oldestKey = pending.keys().next().value;
        if (oldestKey !== undefined) flushKey(oldestKey);
      }
      batch = {
        producer,
        topic: request.topic,
        bootId: request.bootId,
        seq: request.seq,
        hasDoorReceived: phase === 'door-received',
        startedAt: performance.now(),
        estimatedBytes: estimatePublicationHeaderBytes(producer, request.topic, request.bootId, request.seq),
        phases: [],
      };
      pending.set(key, batch);
    }

    batch.phases.push(row);
    batch.estimatedBytes += rowBytes + 1;
    pendingPhases += 1;
    if (phase === 'door-received') batch.hasDoorReceived = true;

    const shouldFlush =
      phase === 'door-response-ready' ||
      outcome === 'refused' ||
      outcome === 'failed' ||
      callerAborted ||
      (phase === 'lane-result' && !batch.hasDoorReceived) ||
      batch.phases.length >= MAX_PUBLICATION_PHASE_BATCH_ROWS ||
      batch.estimatedBytes >= maxBatchBytes;

    if (shouldFlush) {
      flushKey(key);
    } else {
      scheduleSweep();
    }
  };
}

/** Only the immutable transport tuple is retained by the request-scoped hook. */
export function publicationRequestObserver(
  trace: TracePublication | undefined,
  request: Pick<LocalEventPublish, 'topic' | 'bootId' | 'seq'>,
  lane: string,
): RealtimeRequestPhaseHook | undefined {
  if (!trace) return undefined;
  const tuple = { topic: request.topic, bootId: request.bootId, seq: request.seq };
  return (phase) => {
    trace(tuple, phase.phase, {
      lane,
      requestId: phase.requestId,
      elapsedMs: phase.elapsedMs,
    });
  };
}
