import { z } from 'zod';
import type { WireFailurePermanence } from '../../../contracts/src/failure-classification.ts';
import { NodeIdSchema } from '../../../contracts/src/protocol/identity.ts';
import {
  ServiceIdSchema,
  ServiceOperationIdSchema,
} from '../../../contracts/src/service/contracts.ts';
import {
  ServiceCancellationOriginSchema,
  ServicePhaseSchema,
} from '../../../contracts/src/service/diagnostics.ts';
import { CallerProgramSchema } from './audit-summary.ts';

/** Maximum phase entries packed into one `service-phase-batch` journal frame. */
export const MAX_SERVICE_PHASE_BATCH_ROWS = 32;

export const ServiceTraceSchema = z.strictObject({
  kind: z.literal('service-phase'),
  node: NodeIdSchema,
  traceId: z.uuid(),
  requestId: z.uuid().optional(),
  target: NodeIdSchema.optional(),
  service: ServiceIdSchema.optional(),
  operation: ServiceOperationIdSchema.optional(),
  callerProgram: CallerProgramSchema.optional(),
  /** Optional transport lane id (e.g. `direct:<peer>`) when recorded on a direct LAN path. */
  lane: z.string().max(128).optional(),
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
  detail: z.string().max(256).optional(),
  cancellationOrigin: ServiceCancellationOriginSchema.optional(),
});
export type ServiceTrace = z.infer<typeof ServiceTraceSchema>;

export const TARGET_SERVICE_PHASES = new Set<ServiceTrace['phase']>(
  ServicePhaseSchema.shape.phase.options,
);

const ServicePhaseBatchRowSchema = z.strictObject({
  phase: ServiceTraceSchema.shape.phase,
  elapsedMs: z.number().nonnegative(),
  ts: z.iso.datetime(),
  requestId: z.uuid().optional(),
  target: NodeIdSchema.optional(),
  service: ServiceIdSchema.optional(),
  operation: ServiceOperationIdSchema.optional(),
  outcome: z.string().max(32).optional(),
  detail: z.string().max(256).optional(),
  cancellationOrigin: ServiceCancellationOriginSchema.optional(),
});
export type ServicePhaseBatchRow = z.infer<typeof ServicePhaseBatchRowSchema>;

/** Lossless per-trace batch of service phases sharing node/trace identity (and target route metadata when uniform). */
export const ServicePhaseBatchSchema = z.strictObject({
  kind: z.literal('service-phase-batch'),
  node: NodeIdSchema,
  traceId: z.uuid(),
  requestId: z.uuid().optional(),
  target: NodeIdSchema.optional(),
  service: ServiceIdSchema.optional(),
  operation: ServiceOperationIdSchema.optional(),
  callerProgram: CallerProgramSchema.optional(),
  lane: z.string().max(128).optional(),
  phases: z.array(ServicePhaseBatchRowSchema).min(1).max(MAX_SERVICE_PHASE_BATCH_ROWS),
});

const SummaryPermanenceSchema = z.enum([
  'transient',
  'permanent',
  'cancelled',
]) satisfies z.ZodType<WireFailurePermanence>;

/** Bounded per-minute summary of folded service calls, preserving exact totals and latency quantiles. */
export const ServiceSummarySchema = z.strictObject({
  kind: z.literal('service-summary'),
  node: NodeIdSchema,
  side: z.enum(['caller', 'target']),
  windowStart: z.iso.datetime(),
  windowEnd: z.iso.datetime(),
  target: NodeIdSchema.optional(),
  service: ServiceIdSchema.optional(),
  operation: ServiceOperationIdSchema.optional(),
  callerProgram: CallerProgramSchema.optional(),
  /** Present on direct LAN summaries; omitted on brokered summaries so legacy keys stay unchanged. */
  transport: z.literal('direct').optional(),
  outcome: z.string().max(32),
  detail: z.string().max(256).optional(),
  permanence: SummaryPermanenceSchema.optional(),
  cancellationOrigin: ServiceCancellationOriginSchema.optional(),
  overflow: z.literal(true).optional(),
  count: z.number().int().positive(),
  fullCount: z.number().int().nonnegative(),
  p50Ms: z.number().nonnegative(),
  p90Ms: z.number().nonnegative(),
  maxMs: z.number().nonnegative(),
});

export const ServiceTraceRecordSchema = ServiceTraceSchema.extend({
  ts: z.iso.datetime(),
});
export type ServiceTraceRecord = z.infer<typeof ServiceTraceRecordSchema>;

export const ServicePhaseBatchRecordSchema = ServicePhaseBatchSchema.extend({
  ts: z.iso.datetime(),
});

const ServiceSummaryRecordSchema = ServiceSummarySchema.extend({
  ts: z.iso.datetime(),
});

export const ServiceTraceJournalEventSchema = z.discriminatedUnion('kind', [
  ServiceTraceRecordSchema,
  ServicePhaseBatchRecordSchema,
  ServiceSummaryRecordSchema,
]);

function isServiceTraceKind(raw: unknown): boolean {
  if (typeof raw !== 'object' || raw === null || !('kind' in raw)) return true;
  const kind = Reflect.get(raw, 'kind');
  return (
    kind === 'service-phase' ||
    kind === 'service-phase-batch' ||
    kind === 'service-summary'
  );
}

/** Normalize `service-phase` and `service-phase-batch` journal records into flat per-phase entries. */
export function serviceTraceRecords(records: readonly unknown[]): ServiceTraceRecord[] {
  const expanded: ServiceTraceRecord[] = [];
  for (const raw of records) {
    if (!isServiceTraceKind(raw)) continue;
    const entry = ServiceTraceJournalEventSchema.parse(raw);
    if (entry.kind === 'service-summary') continue;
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
        ...(entry.callerProgram === undefined
          ? {}
          : { callerProgram: entry.callerProgram }),
        ...(entry.lane === undefined ? {} : { lane: entry.lane }),
        phase: row.phase,
        elapsedMs: row.elapsedMs,
        ...(row.outcome === undefined ? {} : { outcome: row.outcome }),
        ...(row.detail === undefined ? {} : { detail: row.detail }),
        ...(row.cancellationOrigin === undefined
          ? {}
          : { cancellationOrigin: row.cancellationOrigin }),
        ts: row.ts,
      });
    }
  }
  return expanded;
}

export interface ServiceAuditTotals {
  readonly callerTotal: number;
  readonly targetTotal: number;
  readonly byService: Readonly<Record<string, number>>;
}

/**
 * Computes exact completed service call counts across full phase frames and folded `service-summary`
 * records (`fullTraces + sum(summary.count - summary.fullCount)`).
 */
export function serviceTraceCounts(records: readonly unknown[]): ServiceAuditTotals {
  let callerTotal = 0;
  let targetTotal = 0;
  const byService: Record<string, number> = {};
  const add = (side: 'caller' | 'target', service: string | undefined, n: number) => {
    if (n <= 0) return;
    if (side === 'caller') callerTotal += n;
    else targetTotal += n;
    if (service !== undefined) byService[service] = (byService[service] ?? 0) + n;
  };
  for (const raw of records) {
    if (!isServiceTraceKind(raw)) continue;
    const entry = ServiceTraceJournalEventSchema.parse(raw);
    if (entry.kind === 'service-summary') {
      add(entry.side, entry.service, entry.count - entry.fullCount);
      continue;
    }
    const rows =
      entry.kind === 'service-phase'
        ? [entry]
        : entry.phases.map((row) => ({
            ...row,
            service: row.service ?? entry.service,
          }));
    const last = rows.at(-1);
    if (last === undefined) continue;
    const isTarget = rows.some((row) => TARGET_SERVICE_PHASES.has(row.phase));
    const completed = isTarget
      ? last.phase === 'terminal'
      : last.phase === 'door-terminal' ||
        ((last.phase === 'door-result' || last.phase === 'lane-result') &&
          !rows.some((row) => row.phase === 'door-entry'));
    if (!completed) continue;
    const service =
      [...rows].reverse().find((row) => row.service !== undefined)?.service ??
      entry.service;
    add(isTarget ? 'target' : 'caller', service, 1);
  }
  return { callerTotal, targetTotal, byService };
}

export function estimateBatchHeaderBytes(batch: {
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

export function estimateBatchRowBytes(row: ServicePhaseBatchRow): number {
  return (
    110 +
    row.phase.length +
    (row.requestId === undefined ? 0 : 16 + row.requestId.length) +
    (row.target === undefined ? 0 : 13 + row.target.length) +
    (row.service === undefined ? 0 : 14 + row.service.length) +
    (row.operation === undefined ? 0 : 16 + row.operation.length) +
    (row.outcome === undefined ? 0 : 14 + row.outcome.length) +
    (row.detail === undefined ? 0 : 13 + row.detail.length) +
    (row.cancellationOrigin === undefined ? 0 : 25 + row.cancellationOrigin.length)
  );
}

export function toSingleServiceTrace(
  batch: {
    node: string;
    traceId: string;
    requestId?: string;
    target?: string;
    service?: string;
    operation?: string;
    callerProgram?: string;
    lane?: string;
  },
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
    ...(batch.callerProgram === undefined ? {} : { callerProgram: batch.callerProgram }),
    ...(batch.lane === undefined ? {} : { lane: batch.lane }),
    phase: row.phase,
    elapsedMs: row.elapsedMs,
    ...(row.outcome === undefined ? {} : { outcome: row.outcome }),
    ...(row.detail === undefined ? {} : { detail: row.detail }),
    ...(row.cancellationOrigin === undefined
      ? {}
      : { cancellationOrigin: row.cancellationOrigin }),
  };
}
