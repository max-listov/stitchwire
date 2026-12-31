import {
  classifyWireFailure,
  type WireFailurePermanence,
} from '../../../contracts/src/failure-classification.ts';
import { nowIso } from '../../../contracts/src/protocol/identity.ts';
import type {
  CallerProcess,
  ServiceOutcome,
  ServiceRoute,
} from '../../../contracts/src/service/contracts.ts';
import type {
  ServiceCancellationOrigin,
  ServicePhase,
} from '../../../contracts/src/service/diagnostics.ts';
import type { Audit } from '../broker/audit.ts';
import {
  type CallerProgram,
  callerProgramName,
  type SummaryWindowOptions,
  WindowedSummaryAccumulator,
} from './audit-summary.ts';
import { parseOwnerInvalidRequest } from './ingress-compat.ts';
import { CallerTraceKeyTracker } from './trace-keys.ts';
import {
  estimateBatchHeaderBytes,
  estimateBatchRowBytes,
  MAX_SERVICE_PHASE_BATCH_ROWS,
  type ServicePhaseBatchRow,
  type ServiceTrace,
  TARGET_SERVICE_PHASES,
  toSingleServiceTrace,
} from './trace-schema.ts';

/**
 * Maximum time an incomplete trace batch stays buffered before flushing on its own.
 * Exceeds `SERVICE_MAX_TIMEOUT_MS` (30 s) so slow unary calls finish intact in one trace rather
 * than splitting mid-flight into orphan phase fragments; completed and failed calls flush
 * synchronously on their terminal phase.
 */
const SERVICE_PHASE_FLUSH_MS = 35_000;

/** Default full-trace sampling cadence for fast successful service calls per summary key. */
const DEFAULT_SERVICE_SAMPLE_EVERY_N = 50;

/**
 * Ceiling on concurrently buffered traces in memory so abandoned calls cannot grow memory
 * without bound; inserting past this ceiling flushes the oldest trace immediately.
 */
const MAX_PENDING_SERVICE_TRACES = 4_096;

/** Envelope headroom reserved when checking batch size against the journal's file/event byte ceiling. */
const AUDIT_FRAME_HEADROOM_BYTES = 512;

/** Default per-event byte ceiling matching the diagnostic journal when an audit omits `maxFileBytes`. */
const DEFAULT_MAX_BATCH_BYTES = 256 * 1024;

export type TraceService = (
  call: {
    traceId?: string;
    invocationId?: string;
    id?: string;
    to?: string;
    service?: string;
    operation?: string;
    callerProcess?: CallerProcess;
    lane?: string;
  },
  phase: ServiceTrace['phase'],
  elapsedMs: number,
  outcome?: ServiceOutcome,
) => void;

type ServiceSummaryMeta = {
  readonly side: 'caller' | 'target';
  readonly target?: string;
  readonly service?: string;
  readonly operation?: string;
  readonly callerProgram?: CallerProgram;
  readonly transport?: 'direct';
  readonly outcome: string;
  readonly detail?: string;
  readonly permanence?: WireFailurePermanence;
  readonly cancellationOrigin?: ServiceCancellationOrigin;
};

/** Classifies a `ServiceOutcome` for agent audit logs, surfacing owner `400 invalid-request` refusals as failures. */
function classifyTraceOutcome(outcome: ServiceOutcome | undefined): {
  readonly code: string | undefined;
  readonly detail: string | undefined;
  readonly isFailure: boolean;
  readonly permanence: WireFailurePermanence | undefined;
} {
  if (outcome === undefined) {
    return {
      code: undefined,
      detail: undefined,
      isFailure: false,
      permanence: undefined,
    };
  }
  if (outcome.status === 'failure') {
    return {
      code: outcome.code,
      detail: undefined,
      isFailure: true,
      permanence: classifyWireFailure(outcome)?.permanence,
    };
  }
  const ownerRefusal = parseOwnerInvalidRequest(outcome.httpStatus, outcome.payload);
  if (ownerRefusal !== null) {
    return {
      code: 'invalid-request',
      detail: ownerRefusal.detail,
      isFailure: true,
      permanence: 'permanent',
    };
  }
  return { code: 'received', detail: undefined, isFailure: false, permanence: undefined };
}

type PendingServiceBatch = {
  node: string;
  traceId: string;
  isTarget: boolean;
  requestId?: string;
  target?: string;
  service?: string;
  operation?: string;
  callerProgram?: CallerProgram;
  lane?: string;
  hasDoorEntry: boolean;
  finalOutcome?: ServiceOutcome;
  startedAt: number;
  estimatedBytes: number;
  phases: ServicePhaseBatchRow[];
};

/** No spreads from calls, outcomes or headers: only fixed metadata crosses the journal boundary. */
export function serviceTrace(
  audit: Audit,
  node: string,
  options: SummaryWindowOptions = {},
): TraceService {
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
  const summaryFor = (side: 'caller' | 'target') =>
    new WindowedSummaryAccumulator<ServiceSummaryMeta>(
      (bucket) => {
        audit.write({
          kind: 'service-summary',
          node,
          side,
          windowStart: bucket.windowStart,
          windowEnd: bucket.windowEnd,
          ...(bucket.overflow
            ? { outcome: 'mixed', overflow: true as const }
            : {
                ...(bucket.meta?.target === undefined
                  ? {}
                  : { target: bucket.meta.target }),
                ...(bucket.meta?.service === undefined
                  ? {}
                  : { service: bucket.meta.service }),
                ...(bucket.meta?.operation === undefined
                  ? {}
                  : { operation: bucket.meta.operation }),
                ...(bucket.meta?.callerProgram === undefined
                  ? {}
                  : { callerProgram: bucket.meta.callerProgram }),
                ...(bucket.meta?.transport === undefined
                  ? {}
                  : { transport: bucket.meta.transport }),
                outcome: bucket.meta?.outcome ?? 'unknown',
                ...(bucket.meta?.detail === undefined
                  ? {}
                  : { detail: bucket.meta.detail }),
                ...(bucket.meta?.permanence === undefined
                  ? {}
                  : { permanence: bucket.meta.permanence }),
                ...(bucket.meta?.cancellationOrigin === undefined
                  ? {}
                  : { cancellationOrigin: bucket.meta.cancellationOrigin }),
              }),
          count: bucket.count,
          fullCount: bucket.fullCount,
          p50Ms: bucket.p50Ms,
          p90Ms: bucket.p90Ms,
          maxMs: bucket.maxMs,
        });
      },
      { ...options, defaultSampleEveryN: DEFAULT_SERVICE_SAMPLE_EVERY_N },
    );
  const summaries = summarizeEnabled
    ? { caller: summaryFor('caller'), target: summaryFor('target') }
    : null;
  /** In-flight traces awaiting their terminal phase, bounded by `MAX_PENDING_SERVICE_TRACES`. */
  const pending = new Map<string, PendingServiceBatch>();
  const callerKeys = new CallerTraceKeyTracker<PendingServiceBatch>();
  let pendingPhases = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const clearFlushTimer = (): void => {
    if (timer === undefined) return;
    clearTimeout(timer);
    timer = undefined;
  };

  const writeFullBatch = (batch: PendingServiceBatch): void => {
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
      ...(batch.callerProgram === undefined
        ? {}
        : { callerProgram: batch.callerProgram }),
      ...(batch.lane === undefined ? {} : { lane: batch.lane }),
      phases: batch.phases,
    });
  };

  const emitBatch = (batch: PendingServiceBatch, completed: boolean): void => {
    const finalOutcome = batch.finalOutcome;
    if (!completed || summaries === null || finalOutcome === undefined) {
      writeFullBatch(batch);
      return;
    }
    const last = batch.phases.at(-1);
    const elapsedMs = last?.elapsedMs ?? 0;
    const classified = classifyTraceOutcome(finalOutcome);
    const isFailure = classified.isFailure;
    const outcome = classified.code ?? 'received';
    const detail = classified.detail;
    const permanence = classified.permanence;
    const cancellationOrigin =
      finalOutcome.status === 'failure' && finalOutcome.cancellationOrigin !== undefined
        ? finalOutcome.cancellationOrigin
        : undefined;
    const side = batch.isTarget ? 'target' : 'caller';
    let target = batch.target;
    let service = batch.service;
    let operation = batch.operation;
    for (let i = batch.phases.length - 1; i >= 0; i -= 1) {
      const row = batch.phases[i];
      if (row === undefined) continue;
      if (target === undefined && row.target !== undefined) target = row.target;
      if (service === undefined && row.service !== undefined) service = row.service;
      if (operation === undefined && row.operation !== undefined)
        operation = row.operation;
      if (target !== undefined && service !== undefined && operation !== undefined) break;
    }
    const transport = batch.lane?.startsWith('direct:') ? ('direct' as const) : undefined;
    const key = `${target ?? ''}\0${service ?? ''}\0${operation ?? ''}\0${batch.callerProgram ?? ''}\0${transport ?? ''}\0${outcome}\0${detail ?? ''}\0${cancellationOrigin ?? ''}`;
    const emitFull = summaries[side].record({
      key,
      meta: {
        side,
        ...(target === undefined ? {} : { target }),
        ...(service === undefined ? {} : { service }),
        ...(operation === undefined ? {} : { operation }),
        ...(batch.callerProgram === undefined
          ? {}
          : { callerProgram: batch.callerProgram }),
        ...(transport === undefined ? {} : { transport }),
        outcome,
        ...(detail === undefined ? {} : { detail }),
        ...(permanence === undefined ? {} : { permanence }),
        ...(cancellationOrigin === undefined ? {} : { cancellationOrigin }),
      },
      elapsedMs,
      isFailure,
    });
    if (emitFull) writeFullBatch(batch);
  };

  const flushKey = (key: string, completed = false): void => {
    const batch = pending.get(key);
    if (batch === undefined) return;
    pending.delete(key);
    callerKeys.onFlush(batch.traceId, key);
    pendingPhases -= batch.phases.length;
    emitBatch(batch, completed);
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
        if (now - batch.startedAt >= SERVICE_PHASE_FLUSH_MS) flushKey(key, false);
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
    callerKeys.clearUnbound();
    if (pending.size > 0) {
      const batches = [...pending.values()];
      pending.clear();
      pendingPhases = 0;
      for (const batch of batches) emitBatch(batch, false);
    }
    summaries?.caller.flush();
    summaries?.target.flush();
  };

  if (!bypassBatching) {
    audit.registerBatcher?.({
      flush: flushAll,
      pendingCount: () => pendingPhases,
    });
  }

  return (call, phase, elapsedMs, outcome) => {
    if (call.traceId === undefined) return;
    const callerProgram = callerProgramName(call.callerProcess);
    const classified = classifyTraceOutcome(outcome);
    const outcomeCode = classified.code;
    const outcomeDetail = classified.detail;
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
        ...(callerProgram === undefined ? {} : { callerProgram }),
        ...(call.lane === undefined ? {} : { lane: call.lane }),
        phase,
        elapsedMs,
        ...(outcomeCode === undefined ? {} : { outcome: outcomeCode }),
        ...(outcomeDetail === undefined ? {} : { detail: outcomeDetail }),
        ...(cancellationOrigin === undefined ? {} : { cancellationOrigin }),
      });
      return;
    }

    const isTarget = TARGET_SERVICE_PHASES.has(phase);
    const key = isTarget
      ? `target:${call.traceId}:${call.id ?? ''}`
      : callerKeys.resolve(pending, call.traceId, call.invocationId, call.id, phase);
    if (key === null) return;
    const row: ServicePhaseBatchRow = {
      phase,
      elapsedMs,
      ts: iso(),
      ...(!isTarget && call.id !== undefined ? { requestId: call.id } : {}),
      ...(!isTarget && call.to !== undefined ? { target: call.to } : {}),
      ...(!isTarget && call.service !== undefined ? { service: call.service } : {}),
      ...(!isTarget && call.operation !== undefined ? { operation: call.operation } : {}),
      ...(outcomeCode === undefined ? {} : { outcome: outcomeCode }),
      ...(outcomeDetail === undefined ? {} : { detail: outcomeDetail }),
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
      flushKey(key, false);
      batch = undefined;
    }
    if (
      batch !== undefined &&
      (batch.phases.length >= MAX_SERVICE_PHASE_BATCH_ROWS ||
        batch.estimatedBytes + rowBytes + 1 > maxBatchBytes)
    ) {
      flushKey(key, false);
      batch = undefined;
    }
    if (batch === undefined) {
      if (pending.size >= MAX_PENDING_SERVICE_TRACES) {
        const oldestKey = pending.keys().next().value;
        if (oldestKey !== undefined) flushKey(oldestKey, false);
      }
      batch = {
        node,
        traceId: call.traceId,
        isTarget,
        ...(isTarget && call.id !== undefined ? { requestId: call.id } : {}),
        ...(isTarget && call.to !== undefined ? { target: call.to } : {}),
        ...(isTarget && call.service !== undefined ? { service: call.service } : {}),
        ...(isTarget && call.operation !== undefined
          ? { operation: call.operation }
          : {}),
        ...(callerProgram === undefined ? {} : { callerProgram }),
        ...(call.lane === undefined ? {} : { lane: call.lane }),
        hasDoorEntry: phase === 'door-entry',
        startedAt: performance.now(),
        estimatedBytes: 0,
        phases: [],
      };
      batch.estimatedBytes = estimateBatchHeaderBytes(batch);
      pending.set(key, batch);
    } else {
      if (batch.callerProgram === undefined && callerProgram !== undefined) {
        batch.callerProgram = callerProgram;
      }
      if (batch.lane === undefined && call.lane !== undefined) {
        batch.lane = call.lane;
      }
    }

    batch.phases.push(row);
    batch.estimatedBytes += rowBytes + 1;
    pendingPhases += 1;
    if (phase === 'door-entry') batch.hasDoorEntry = true;
    if (outcome !== undefined) batch.finalOutcome = outcome;

    const isCompleted =
      phase === 'terminal' ||
      phase === 'door-terminal' ||
      ((phase === 'door-result' || phase === 'lane-result') && !batch.hasDoorEntry);
    const hitCap =
      batch.phases.length >= MAX_SERVICE_PHASE_BATCH_ROWS ||
      batch.estimatedBytes >= maxBatchBytes;

    if (isCompleted) {
      if (phase === 'door-terminal') callerKeys.markTerminal(key);
      flushKey(key, true);
    } else if (hitCap) {
      flushKey(key, false);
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
    private readonly lane?: string,
  ) {}
  mark(phase: ServicePhase['phase'], outcome?: ServiceOutcome): void {
    const elapsedMs = performance.now() - this.start;
    if (this.phases.length < 16) this.phases.push({ phase, elapsedMs });
    this.write?.(
      this.lane === undefined ? this.call : { ...this.call, lane: this.lane },
      phase,
      elapsedMs,
      outcome,
    );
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
