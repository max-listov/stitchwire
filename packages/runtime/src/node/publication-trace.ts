import type { RealtimeRequestPhaseHook } from 'stitchkit';
import type { LocalEventPublish } from '../../../contracts/src/door/requests.ts';
import { nowIso } from '../../../contracts/src/protocol/identity.ts';
import type { Audit } from '../broker/audit.ts';
import {
  type CallerProgram,
  type SummaryWindowOptions,
  WindowedSummaryAccumulator,
} from '../service/audit-summary.ts';
import {
  MAX_PUBLICATION_PHASE_BATCH_ROWS,
  type PublicationPhaseBatchRow,
  type PublicationTrace,
} from './publication-trace-schema.ts';

/**
 * Maximum time an incomplete publication trace batch stays buffered before flushing on its own.
 * Exceeds routine broker acknowledgement ceilings so slow publications complete in one trace.
 */
const PUBLICATION_PHASE_FLUSH_MS = 35_000;

/** Default full-trace sampling cadence for fast accepted publications per summary key. */
const DEFAULT_PUBLICATION_SAMPLE_EVERY_N = 100;

/**
 * Ceiling on concurrently buffered publication traces in memory so abandoned publications cannot
 * grow memory without bound; inserting past this ceiling flushes the oldest trace immediately.
 */
const MAX_PENDING_PUBLICATION_TRACES = 4_096;

/** Envelope headroom reserved when checking batch size against the journal's file/event byte ceiling. */
const AUDIT_FRAME_HEADROOM_BYTES = 512;

/** Default per-event byte ceiling matching the diagnostic journal when an audit omits `maxFileBytes`. */
const DEFAULT_MAX_BATCH_BYTES = 256 * 1024;

export type TracePublication = (
  request: Pick<LocalEventPublish, 'topic' | 'bootId' | 'seq'>,
  phase: PublicationTrace['phase'],
  fields: Pick<PublicationTrace, 'elapsedMs'> &
    Partial<
      Pick<
        PublicationTrace,
        'lane' | 'outcome' | 'callerAborted' | 'requestId' | 'callerProgram'
      >
    >,
) => void;

type PublicationSummaryMeta = {
  readonly topic: string;
  readonly phase: 'door-response-ready' | 'lane-result';
  readonly lane: string | null;
  readonly callerProgram?: CallerProgram;
  readonly outcome: 'accepted' | 'refused' | 'failed';
  readonly callerAborted: boolean;
};

type PendingPublicationBatch = {
  producer: string;
  topic: string;
  bootId: string;
  seq: number;
  callerProgram?: CallerProgram;
  hasDoorReceived: boolean;
  anyAborted: boolean;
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
export function publicationTrace(
  audit: Audit,
  producer: string,
  options: SummaryWindowOptions = {},
): TracePublication {
  // Tiny queue ceilings (<= 2) exist specifically to assert per-record drop/refusal bounds;
  // bypass batching and summarization so those ceilings remain directly observable.
  const bypassBatching = audit.queueLimit !== undefined && audit.queueLimit <= 2;
  const summarizeEnabled = !bypassBatching && options.summarize !== false;
  const maxBatchBytes = Math.max(
    256,
    Math.min(DEFAULT_MAX_BATCH_BYTES, audit.maxFileBytes ?? DEFAULT_MAX_BATCH_BYTES) -
      AUDIT_FRAME_HEADROOM_BYTES,
  );
  const iso = options.nowIso ?? nowIso;
  const summaryFor = (phase: 'door-response-ready' | 'lane-result') =>
    new WindowedSummaryAccumulator<PublicationSummaryMeta>(
      (bucket) => {
        audit.write({
          kind: 'publication-summary',
          producer,
          phase,
          windowStart: bucket.windowStart,
          windowEnd: bucket.windowEnd,
          ...(bucket.overflow
            ? {
                lane: null,
                outcome: 'mixed' as const,
                callerAborted: false,
                overflow: true as const,
              }
            : {
                ...(bucket.meta?.topic === undefined ? {} : { topic: bucket.meta.topic }),
                lane: bucket.meta?.lane ?? null,
                ...(bucket.meta?.callerProgram === undefined
                  ? {}
                  : { callerProgram: bucket.meta.callerProgram }),
                outcome: bucket.meta?.outcome ?? 'failed',
                callerAborted: bucket.meta?.callerAborted ?? false,
              }),
          count: bucket.count,
          fullCount: bucket.fullCount,
          p50Ms: bucket.p50Ms,
          p90Ms: bucket.p90Ms,
          maxMs: bucket.maxMs,
        });
      },
      { ...options, defaultSampleEveryN: DEFAULT_PUBLICATION_SAMPLE_EVERY_N },
    );
  const summaries = summarizeEnabled
    ? {
        door: summaryFor('door-response-ready'),
        lane: summaryFor('lane-result'),
      }
    : null;
  /** In-flight publication traces awaiting completion, bounded by `MAX_PENDING_PUBLICATION_TRACES`. */
  const pending = new Map<string, PendingPublicationBatch>();
  let pendingPhases = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const clearFlushTimer = (): void => {
    if (timer === undefined) return;
    clearTimeout(timer);
    timer = undefined;
  };

  const writeFullBatch = (batch: PendingPublicationBatch): void => {
    if (batch.phases.length === 1) {
      const only = batch.phases[0];
      if (only !== undefined) {
        audit.write({
          kind: 'publication-phase',
          producer: batch.producer,
          topic: batch.topic,
          bootId: batch.bootId,
          seq: batch.seq,
          ...(batch.callerProgram === undefined
            ? {}
            : { callerProgram: batch.callerProgram }),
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
      ...(batch.callerProgram === undefined
        ? {}
        : { callerProgram: batch.callerProgram }),
      phases: batch.phases,
    });
  };

  const emitBatch = (batch: PendingPublicationBatch, completed: boolean): void => {
    const last = batch.phases.at(-1);
    if (
      !completed ||
      summaries === null ||
      last === undefined ||
      last.outcome === 'pending' ||
      (last.phase !== 'door-response-ready' && last.phase !== 'lane-result')
    ) {
      writeFullBatch(batch);
      return;
    }
    const callerAborted = batch.anyAborted || last.callerAborted;
    const isFailure = last.outcome !== 'accepted' || callerAborted;
    const targetSummary =
      last.phase === 'door-response-ready' ? summaries.door : summaries.lane;
    const key = `${batch.topic}\0${last.lane ?? ''}\0${batch.callerProgram ?? ''}\0${last.outcome}\0${callerAborted ? '1' : '0'}`;
    const emitFull = targetSummary.record({
      key,
      meta: {
        topic: batch.topic,
        phase: last.phase,
        lane: last.lane,
        ...(batch.callerProgram === undefined
          ? {}
          : { callerProgram: batch.callerProgram }),
        outcome: last.outcome,
        callerAborted,
      },
      elapsedMs: last.elapsedMs,
      isFailure,
    });
    if (emitFull) writeFullBatch(batch);
  };

  const flushKey = (key: string, completed = false): void => {
    const batch = pending.get(key);
    if (batch === undefined) return;
    pending.delete(key);
    pendingPhases -= batch.phases.length;
    emitBatch(batch, completed);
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
        if (now - batch.startedAt >= PUBLICATION_PHASE_FLUSH_MS) flushKey(key, false);
        else if (batch.startedAt < oldestRemaining) oldestRemaining = batch.startedAt;
      }
      if (pending.size > 0 && Number.isFinite(oldestRemaining)) {
        scheduleSweep(
          Math.max(1, Math.ceil(PUBLICATION_PHASE_FLUSH_MS - (now - oldestRemaining))),
        );
      }
    }, delayMs);
    timer.unref();
  };

  const flushAll = (): void => {
    clearFlushTimer();
    if (pending.size > 0) {
      const batches = [...pending.values()];
      pending.clear();
      pendingPhases = 0;
      for (const batch of batches) emitBatch(batch, false);
    }
    summaries?.door.flush();
    summaries?.lane.flush();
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
        ...(fields.callerProgram === undefined
          ? {}
          : { callerProgram: fields.callerProgram }),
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
      ts: iso(),
    };
    const rowBytes = estimatePublicationRowBytes(row);

    let batch = pending.get(key);
    if (
      batch !== undefined &&
      (batch.phases.length >= MAX_PUBLICATION_PHASE_BATCH_ROWS ||
        batch.estimatedBytes + rowBytes + 1 > maxBatchBytes)
    ) {
      flushKey(key, false);
      batch = undefined;
    }
    if (batch === undefined) {
      if (pending.size >= MAX_PENDING_PUBLICATION_TRACES) {
        const oldestKey = pending.keys().next().value;
        if (oldestKey !== undefined) flushKey(oldestKey, false);
      }
      batch = {
        producer,
        topic: request.topic,
        bootId: request.bootId,
        seq: request.seq,
        ...(fields.callerProgram === undefined
          ? {}
          : { callerProgram: fields.callerProgram }),
        hasDoorReceived: phase === 'door-received',
        anyAborted: callerAborted,
        startedAt: performance.now(),
        estimatedBytes: estimatePublicationHeaderBytes(
          producer,
          request.topic,
          request.bootId,
          request.seq,
        ),
        phases: [],
      };
      pending.set(key, batch);
    } else if (batch.callerProgram === undefined && fields.callerProgram !== undefined) {
      batch.callerProgram = fields.callerProgram;
    }

    batch.phases.push(row);
    batch.estimatedBytes += rowBytes + 1;
    pendingPhases += 1;
    if (phase === 'door-received') batch.hasDoorReceived = true;
    if (callerAborted) batch.anyAborted = true;

    const isCompleted =
      phase === 'door-response-ready' ||
      (phase === 'lane-result' && !batch.hasDoorReceived);
    const hitCap =
      batch.phases.length >= MAX_PUBLICATION_PHASE_BATCH_ROWS ||
      batch.estimatedBytes >= maxBatchBytes;

    if (isCompleted) {
      flushKey(key, true);
    } else if (hitCap) {
      flushKey(key, false);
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
