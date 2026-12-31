import { chmodSync, existsSync, lstatSync } from 'node:fs';
import type { DiagnosticJournal, DiagnosticJournalConfig } from 'stitchkit/application';
import { createDiagnosticJournal } from 'stitchkit/application/diagnostic-journal';
import type { z } from 'zod';
import type { AuditStatus } from '../../../contracts/src/door/status.ts';
import { nowIso } from '../../../contracts/src/protocol/identity.ts';
import { type AuditRotation, AuditRotationSchema } from '../config/broker.ts';
import { ensureStateDir } from '../config/io.ts';
import { wireLogger } from '../logger.ts';
import {
  PublicationPhaseBatchRecordSchema,
  publicationTraceRecords,
} from '../node/publication-trace-schema.ts';
import { ServiceAuditBatchSchema } from '../service/audit-schema.ts';
import {
  ServicePhaseBatchRecordSchema,
  serviceTraceRecords,
} from '../service/trace-schema.ts';
import { describeLock } from './audit-lock.ts';
import { type AuditEvent, AuditRecordSchema } from './audit-schema.ts';
import { ServiceAuditBatcher, serviceAuditRecords } from './service-audit.ts';

/** Pre-flush hook registered by lossless trace batchers sharing one audit writer. */
export interface AuditBatchHook {
  flush(): void;
  pendingCount(): number;
}

/** Bounded append-only broker decisions. StitchKit owns storage, queueing, rotation and locking. */
export interface Audit {
  write(event: AuditEvent): void;
  status(): AuditStatus;
  flush(): Promise<void>;
  /** Drain pending facts and release the exclusive writer lock. */
  close(): Promise<void>;
  /** Configured journal queue ceiling (`maxPendingItems`). */
  readonly queueLimit?: number;
  /** Configured active file rotation ceiling in bytes (`maxFileBytes`). */
  readonly maxFileBytes?: number;
  /** Whether `close()` has begun so callers can bypass batching and observe post-close refusals synchronously. */
  readonly closed?: boolean;
  /** Register a trace batcher so `flush()`, `close()`, and `status().queued` include buffered phases. */
  registerBatcher?(hook: AuditBatchHook): void;
}

/** Oversized decisions are explicitly refused and counted rather than written without a bound. */
const MAX_AUDIT_EVENT_BYTES = 256 * 1024;

async function openJournal<Schema extends z.ZodType>(
  path: string,
  config: DiagnosticJournalConfig<Schema>,
): Promise<DiagnosticJournal<z.input<Schema>>> {
  try {
    return await createDiagnosticJournal(config);
  } catch (error) {
    const detail = String(error);
    if (detail.includes('EEXIST') && detail.includes('.lock')) {
      throw new Error(await describeLock(path, `${path}.lock`, error), { cause: error });
    }
    throw error;
  }
}

/**
 * Async because taking the journal's exclusive lock is I/O, and because that is the moment a
 * second live writer is refused. Both callers create this inside a managed resource's `start`,
 * which is where an awaited acquisition belongs.
 */
export async function createAudit(
  path: string,
  queueLimit = 4_096,
  rotation: AuditRotation = AuditRotationSchema.parse(undefined),
  eventSchema: z.ZodType = AuditRecordSchema,
): Promise<Audit> {
  ensureStateDir(path);
  // Storage mode applies only when creating files; existing journals must also be private.
  if (existsSync(path)) {
    try {
      const file = lstatSync(path);
      if (file.isFile() && (file.mode & 0o777) !== 0o600) chmodSync(path, 0o600);
    } catch (error) {
      wireLogger.error('[wire] could not tighten audit journal mode', { path, error });
    }
  }
  let lastFailure: string | null = null;
  const journal = await openJournal(path, {
    eventSchema,
    path,
    // `keep` counts ROLLED generations; `maxFiles` counts every retained file including the active
    // one. The schema keeps `keep` at one or more because tail recovery needs a generation to move
    // a torn active file into (`maxFiles >= 2`).
    limits: {
      maxEventBytes: MAX_AUDIT_EVENT_BYTES,
      maxPendingItems: queueLimit,
      maxPendingBytes: queueLimit * MAX_AUDIT_EVENT_BYTES,
      maxFileBytes: rotation.maxBytes,
      maxFiles: rotation.keep + 1,
    },
    // Without a rolled generation there is nothing to compress, and the journal refuses the option.
    compression: rotation.keep > 0 ? 'gzip' : 'none',
    mode: 0o600,
    // A broker that refuses to start over a damaged diagnostic file loses every later decision, so
    // the file is moved aside instead — never deleted — and listed in the status until the operator
    // removes it. Opening checks the last line of each file, not every row: every retained row
    // parsed on each restart would make the restart itself the cost.
    onStartupRefusal: 'quarantine',
    startupScan: 'tails',
    // Reclaim only a provably dead writer; age alone must never displace a live owner.
    lock: 'reclaim-stale',
    onFailure: (failure) => {
      lastFailure = `audit journal ${failure.phase} failed: ${String(failure.error)}`;
      wireLogger.error('[wire] audit journal failed', {
        phase: failure.phase,
        error: failure.error,
      });
    },
  });
  let closed = false;
  let serviceOrdinal = 0;
  let extraDropped = 0;
  const batchers: AuditBatchHook[] = [];
  const flushBatchers = (): void => {
    for (const batcher of batchers) batcher.flush();
  };
  const maxRecordBytes = Math.min(MAX_AUDIT_EVENT_BYTES, rotation.maxBytes);
  const submit = (record: z.input<typeof AuditRecordSchema>): void => {
    // Compaction must not turn individually admissible facts into an oversized frame. Reserve
    // bounded envelope headroom; skip the extra pre-serialization on ordinary small phase batches
    // when the configured file ceiling is far above their maximum size.
    const needsSizeGuard =
      record.kind === 'service-batch'
        ? maxRecordBytes < 16_384 || record.rows.length > 8
        : record.kind === 'service-phase-batch' ||
            record.kind === 'publication-phase-batch'
          ? maxRecordBytes < 16_384 || record.phases.length > 16
          : false;
    if (
      needsSizeGuard &&
      Buffer.byteLength(JSON.stringify(record)) + 512 > maxRecordBytes
    ) {
      if (record.kind === 'service-batch') {
        const parsed = ServiceAuditBatchSchema.safeParse(record);
        if (parsed.success) {
          for (const fact of serviceAuditRecords(parsed.data)) submit(fact);
          return;
        }
      } else if (record.kind === 'service-phase-batch') {
        const parsed = ServicePhaseBatchRecordSchema.safeParse(record);
        if (parsed.success) {
          for (const fact of serviceTraceRecords([parsed.data])) submit(fact);
          return;
        }
      } else {
        const parsed = PublicationPhaseBatchRecordSchema.safeParse(record);
        if (parsed.success) {
          for (const fact of publicationTraceRecords([parsed.data])) submit(fact);
          return;
        }
      }
    }
    const submitted = journal.submit(record);
    if (submitted.outcome === 'refused') {
      if (record.kind === 'service-batch')
        extraDropped += Math.max(0, record.rows.length - 1);
      else if (
        record.kind === 'service-phase-batch' ||
        record.kind === 'publication-phase-batch'
      )
        extraDropped += Math.max(0, record.phases.length - 1);
      lastFailure = `audit record refused: ${submitted.reason}`;
      wireLogger.error('[wire] audit record refused', { reason: submitted.reason });
    }
  };
  const services = new ServiceAuditBatcher((record) =>
    submit(record.kind === 'service-batch' ? { ...record, ts: nowIso() } : record),
  );
  return {
    queueLimit,
    maxFileBytes: rotation.maxBytes,
    get closed() {
      return closed;
    },
    registerBatcher(hook) {
      batchers.push(hook);
    },
    write(event) {
      // Observation time belongs to the writer, independently of caller-provided timestamps.
      const record = { ...event, ts: nowIso() };
      // Other kinds do not flush pending service facts: a live broker writes an event publication
      // between almost every two of them, and flushing on each left batches of about two rows.
      // Service facts are ordered by their ordinal and timestamp, not by journal position.
      if (record.kind === 'service' && !closed)
        services.record({ ...record, ordinal: ++serviceOrdinal });
      else
        submit(
          record.kind === 'service' ? { ...record, ordinal: ++serviceOrdinal } : record,
        );
    },
    status() {
      const journalStatus = journal.getStatus();
      const pendingBatchPhases = batchers.reduce(
        (total, batcher) => total + batcher.pendingCount(),
        0,
      );
      return {
        queued: journalStatus.pendingItems + services.pendingRows + pendingBatchPhases,
        dropped: journalStatus.refused + extraDropped,
        writeFailures: journalStatus.failedRecords + journalStatus.rotationFailures,
        lastFailure,
        ...(journalStatus.recovery === undefined
          ? {}
          : { recovery: journalStatus.recovery }),
        journal: {
          path,
          bytes: journalStatus.currentFileBytes,
          // Retained files include the active one; this status counts only rolled generations.
          generations: Math.max(0, journalStatus.retainedFiles - 1),
          maxBytes: journalStatus.limits.maxFileBytes,
          keep: rotation.keep,
          rotations: journalStatus.rotations,
          totalBytes: journalStatus.totalBytes,
          // Not a write failure: the generation stays readable as plain text and is tried again.
          compressionFailures: journalStatus.compression?.failures ?? 0,
        },
      };
    },
    async flush() {
      flushBatchers();
      services.flush();
      await journal.flush();
    },
    async close() {
      closed = true;
      flushBatchers();
      services.flush();
      await journal.close();
    },
  };
}
