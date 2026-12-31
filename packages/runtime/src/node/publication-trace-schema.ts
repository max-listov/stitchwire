import { RealtimeRequestPhaseSchema } from 'stitchkit';
import { z } from 'zod';
import { TopicNameSchema } from '../../../contracts/src/protocol/event.ts';
import { NodeIdSchema } from '../../../contracts/src/protocol/identity.ts';
import { CallerProgramSchema } from '../service/audit-summary.ts';

/** Maximum phase entries packed into one `publication-phase-batch` journal frame. */
export const MAX_PUBLICATION_PHASE_BATCH_ROWS = 32;

export const PublicationTraceSchema = z
  .object({
    kind: z.literal('publication-phase'),
    producer: NodeIdSchema,
    topic: TopicNameSchema,
    bootId: z.uuid(),
    seq: z.number().int().nonnegative(),
    callerProgram: CallerProgramSchema.optional(),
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
export type PublicationTrace = z.infer<typeof PublicationTraceSchema>;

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
export type PublicationPhaseBatchRow = z.infer<typeof PublicationPhaseBatchRowSchema>;

/** Lossless per-publication batch of phases sharing the immutable `(producer, topic, bootId, seq)` tuple. */
export const PublicationPhaseBatchSchema = z
  .object({
    kind: z.literal('publication-phase-batch'),
    producer: NodeIdSchema,
    topic: TopicNameSchema,
    bootId: z.uuid(),
    seq: z.number().int().nonnegative(),
    callerProgram: CallerProgramSchema.optional(),
    phases: z
      .array(PublicationPhaseBatchRowSchema)
      .min(1)
      .max(MAX_PUBLICATION_PHASE_BATCH_ROWS),
  })
  .strict();

/** Bounded per-minute summary of folded publication completions and trailing lane acks. */
export const PublicationSummarySchema = z
  .object({
    kind: z.literal('publication-summary'),
    producer: NodeIdSchema,
    topic: TopicNameSchema.optional(),
    phase: z.enum(['door-response-ready', 'lane-result']),
    lane: z.string().max(128).nullable(),
    callerProgram: CallerProgramSchema.optional(),
    outcome: z.enum(['accepted', 'refused', 'failed', 'mixed']),
    callerAborted: z.boolean(),
    overflow: z.literal(true).optional(),
    count: z.number().int().positive(),
    fullCount: z.number().int().nonnegative(),
    p50Ms: z.number().nonnegative(),
    p90Ms: z.number().nonnegative(),
    maxMs: z.number().nonnegative(),
    windowStart: z.iso.datetime(),
    windowEnd: z.iso.datetime(),
  })
  .strict();

export const PublicationTraceRecordSchema = PublicationTraceSchema.extend({
  ts: z.iso.datetime(),
});
export type PublicationTraceRecord = z.infer<typeof PublicationTraceRecordSchema>;

export const PublicationPhaseBatchRecordSchema = PublicationPhaseBatchSchema.extend({
  ts: z.iso.datetime(),
});

const PublicationSummaryRecordSchema = PublicationSummarySchema.extend({
  ts: z.iso.datetime(),
});

export const PublicationTraceJournalEventSchema = z.discriminatedUnion('kind', [
  PublicationTraceRecordSchema,
  PublicationPhaseBatchRecordSchema,
  PublicationSummaryRecordSchema,
]);

/** Normalize `publication-phase` and `publication-phase-batch` journal records into flat per-phase entries. */
export function publicationTraceRecords(
  records: readonly unknown[],
): PublicationTraceRecord[] {
  const expanded: PublicationTraceRecord[] = [];
  for (const raw of records) {
    const entry = PublicationTraceJournalEventSchema.parse(raw);
    if (entry.kind === 'publication-summary') continue;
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
        ...(entry.callerProgram === undefined
          ? {}
          : { callerProgram: entry.callerProgram }),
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

export interface PublicationAuditTotals {
  readonly doorTotal: number;
  readonly laneTotal: number;
  readonly byTopic: Readonly<Record<string, number>>;
}

/**
 * Computes exact publication totals across full phase frames and folded `publication-summary`
 * records (`door-response-ready` counts publications once; `lane-result` tracks trailing lanes).
 */
export function publicationTraceCounts(
  records: readonly unknown[],
): PublicationAuditTotals {
  let doorTotal = 0;
  let laneTotal = 0;
  const byTopic: Record<string, number> = {};
  const addDoor = (topic: string | undefined, n: number) => {
    if (n <= 0) return;
    doorTotal += n;
    if (topic !== undefined) byTopic[topic] = (byTopic[topic] ?? 0) + n;
  };
  for (const raw of records) {
    const entry = PublicationTraceJournalEventSchema.parse(raw);
    if (entry.kind === 'publication-summary') {
      const folded = entry.count - entry.fullCount;
      if (entry.phase === 'door-response-ready') addDoor(entry.topic, folded);
      else laneTotal += folded;
      continue;
    }
    const rows = entry.kind === 'publication-phase' ? [entry] : entry.phases;
    const last = rows.at(-1);
    if (last === undefined) continue;
    if (last.phase === 'door-response-ready') addDoor(entry.topic, 1);
    else if (
      last.phase === 'lane-result' &&
      !rows.some((r) => r.phase === 'door-received')
    )
      laneTotal += 1;
  }
  return { doorTotal, laneTotal, byTopic };
}
