import { basename } from 'node:path';
import { z } from 'zod';
import { nowIso } from '../../../contracts/src/protocol/identity.ts';
import type { CallerProcess } from '../../../contracts/src/service/contracts.ts';

/** Bounded generic OS program name (never a full filesystem path, argv or payload). */
export const CallerProgramSchema = z.string().min(1).max(128);
export type CallerProgram = z.infer<typeof CallerProgramSchema>;

/** Extracts a bounded program name from kernel-observed caller identity. */
export function callerProgramName(
  callerProcess?: Pick<CallerProcess, 'name' | 'executable'>,
): CallerProgram | undefined {
  const raw =
    callerProcess?.name?.trim() ||
    (callerProcess?.executable ? basename(callerProcess.executable).trim() : '');
  if (!raw) return undefined;
  return raw.slice(0, 128);
}

/** Default aggregation window for summarized agent audit records (1 minute). */
const DEFAULT_SUMMARY_WINDOW_MS = 60_000;

/** Default latency ceiling above which a call or publication is always written in full (1 s). */
const DEFAULT_SLOW_THRESHOLD_MS = 1_000;

/** Ceiling on distinct summary keys kept in memory per window; excess rolls into one overflow row. */
const DEFAULT_MAX_SUMMARY_KEYS = 256;

/** Ceiling on per-key success-sampling counters retained across windows so memory stays bounded. */
const MAX_SAMPLE_COUNTERS = 4_096;

/** Base edge (ms) of the first logarithmic octave in `LatencyHistogram`. */
const HISTOGRAM_BASE_MS = 0.25;
/** Linear sub-buckets per power-of-2 octave (at most ~12.5% relative step between adjacent edges). */
const HISTOGRAM_SUB_BUCKETS = 4;
/** Number of power-of-2 octaves above `HISTOGRAM_BASE_MS` (`0.25 * 2^19 = 131,072 ms`). */
const HISTOGRAM_OCTAVES = 19;
/** Total fixed slots: underflow (`< 0.25 ms`) + `19 * 4` log-linear slots + overflow (`>= 131,072 ms`). */
const HISTOGRAM_BUCKET_COUNT = 1 + HISTOGRAM_OCTAVES * HISTOGRAM_SUB_BUCKETS + 1;
const HISTOGRAM_MAX_MS = HISTOGRAM_BASE_MS * 2 ** HISTOGRAM_OCTAVES;

function roundMs(ms: number): number {
  return Math.round(ms * 100) / 100;
}

function bucketIndexFor(ms: number): number {
  if (!Number.isFinite(ms) || ms <= 0) return 0;
  if (ms < HISTOGRAM_BASE_MS) return 0;
  if (ms >= HISTOGRAM_MAX_MS) return HISTOGRAM_BUCKET_COUNT - 1;
  const scaled = ms / HISTOGRAM_BASE_MS;
  const octave = Math.floor(Math.log2(scaled));
  const octaveBase = 2 ** octave;
  const sub = Math.min(
    HISTOGRAM_SUB_BUCKETS - 1,
    Math.floor(((scaled - octaveBase) / octaveBase) * HISTOGRAM_SUB_BUCKETS),
  );
  return 1 + octave * HISTOGRAM_SUB_BUCKETS + sub;
}

function bucketUpperBoundMs(index: number): number {
  if (index <= 0) return HISTOGRAM_BASE_MS;
  if (index >= HISTOGRAM_BUCKET_COUNT - 1) return Number.POSITIVE_INFINITY;
  const offset = index - 1;
  const octave = Math.floor(offset / HISTOGRAM_SUB_BUCKETS);
  const sub = offset % HISTOGRAM_SUB_BUCKETS;
  return HISTOGRAM_BASE_MS * 2 ** octave * (1 + (sub + 1) / HISTOGRAM_SUB_BUCKETS);
}

/**
 * Fixed-memory streaming latency histogram (`Uint32Array`, 312 bytes per key).
 * Tracks exact count and maximum and estimates `p50`/`p90` without retaining individual samples.
 */
export class LatencyHistogram {
  private readonly buckets = new Uint32Array(HISTOGRAM_BUCKET_COUNT);
  private total = 0;
  private max = 0;

  record(elapsedMs: number): void {
    const value = Number.isFinite(elapsedMs) && elapsedMs > 0 ? elapsedMs : 0;
    this.total += 1;
    if (value > this.max) this.max = value;
    const index = bucketIndexFor(value);
    this.buckets[index] = (this.buckets[index] ?? 0) + 1;
  }

  get count(): number {
    return this.total;
  }

  get maxMs(): number {
    return roundMs(this.max);
  }

  quantile(q: number): number {
    if (this.total === 0) return 0;
    if (this.total === 1) return roundMs(this.max);
    const target = Math.max(1, Math.ceil(this.total * q));
    let seen = 0;
    for (let i = 0; i < HISTOGRAM_BUCKET_COUNT; i += 1) {
      seen += this.buckets[i] ?? 0;
      if (seen >= target) {
        const upper = bucketUpperBoundMs(i);
        return roundMs(Math.min(this.max, upper));
      }
    }
    return roundMs(this.max);
  }
}

export interface SummaryWindowOptions {
  /** Set `false` to disable summarization and emit every completed trace in full. */
  readonly summarize?: boolean;
  /** Window duration in milliseconds before active summary buckets flush automatically. */
  readonly summaryWindowMs?: number;
  /** Elapsed time threshold in milliseconds above which a call/publication is written in full. */
  readonly slowThresholdMs?: number;
  /** Emit 1 full successful trace out of every N per key (always emitting the 1st). */
  readonly sampleEveryN?: number;
  /** Maximum distinct summary keys per window before folding additional keys into overflow. */
  readonly maxSummaryKeys?: number;
  /** Monotonic/wall clock override for deterministic tests and offline replay. */
  readonly nowMs?: () => number;
  /** Wall timestamp formatter paired with `nowMs` for deterministic windows. */
  readonly nowIso?: () => string;
}

export interface FlushedSummaryBucket<Meta> {
  readonly windowStart: string;
  readonly windowEnd: string;
  readonly meta: Meta | null;
  readonly overflow: boolean;
  readonly count: number;
  readonly fullCount: number;
  readonly p50Ms: number;
  readonly p90Ms: number;
  readonly maxMs: number;
}

interface ActiveBucket<Meta> {
  readonly meta: Meta;
  count: number;
  fullCount: number;
  readonly histogram: LatencyHistogram;
}

interface OverflowBucket {
  count: number;
  fullCount: number;
  readonly histogram: LatencyHistogram;
}

/**
 * Bounded per-window aggregator shared by agent service and publication audit journals.
 * Decides whether each completed trace must be written in full (first failure per key/window,
 * slow trace, or every N-th success) and folds the remainder into one compact summary per key
 * per window with bounded key cardinality and O(1) quantile estimation.
 */
export class WindowedSummaryAccumulator<Meta> {
  private readonly windowMs: number;
  private readonly slowThresholdMs: number;
  private readonly sampleEveryN: number;
  private readonly maxKeys: number;
  private readonly nowMs: () => number;
  private readonly iso: () => string;
  private readonly buckets = new Map<string, ActiveBucket<Meta>>();
  private overflow: OverflowBucket | null = null;
  private readonly fullFailuresSeen = new Set<string>();
  private readonly successCounters = new Map<string, number>();
  private windowStartedAt: number | null = null;
  private windowStartIso: string | null = null;
  private timer: ReturnType<typeof setTimeout> | undefined;

  constructor(
    private readonly onFlush: (bucket: FlushedSummaryBucket<Meta>) => void,
    options: SummaryWindowOptions & { readonly defaultSampleEveryN: number },
  ) {
    this.windowMs = Math.max(1, options.summaryWindowMs ?? DEFAULT_SUMMARY_WINDOW_MS);
    this.slowThresholdMs = Math.max(
      0,
      options.slowThresholdMs ?? DEFAULT_SLOW_THRESHOLD_MS,
    );
    this.sampleEveryN = Math.max(1, options.sampleEveryN ?? options.defaultSampleEveryN);
    this.maxKeys = Math.max(1, options.maxSummaryKeys ?? DEFAULT_MAX_SUMMARY_KEYS);
    this.nowMs = options.nowMs ?? (() => performance.now());
    this.iso = options.nowIso ?? nowIso;
  }

  /**
   * Records one completed trace and returns `true` when the caller should also emit the full
   * per-phase trace frame.
   */
  record(input: {
    readonly key: string;
    readonly meta: Meta;
    readonly elapsedMs: number;
    readonly isFailure: boolean;
  }): boolean {
    const now = this.nowMs();
    if (this.windowStartedAt !== null && now - this.windowStartedAt >= this.windowMs) {
      this.flush();
    }
    if (this.windowStartedAt === null) {
      this.windowStartedAt = now;
      this.windowStartIso = this.iso();
      this.scheduleTimer();
    }

    let emitFull = false;
    if (input.isFailure) {
      if (
        !this.fullFailuresSeen.has(input.key) &&
        this.fullFailuresSeen.size < this.maxKeys
      ) {
        this.fullFailuresSeen.add(input.key);
        emitFull = true;
      }
    } else if (input.elapsedMs >= this.slowThresholdMs) {
      emitFull = true;
    } else {
      const nextCount = (this.successCounters.get(input.key) ?? 0) + 1;
      if (
        !this.successCounters.has(input.key) &&
        this.successCounters.size >= MAX_SAMPLE_COUNTERS
      ) {
        const oldest = this.successCounters.keys().next().value;
        if (oldest !== undefined) this.successCounters.delete(oldest);
      }
      this.successCounters.set(input.key, nextCount);
      emitFull =
        this.sampleEveryN <= 1 ||
        nextCount === 1 ||
        (nextCount - 1) % this.sampleEveryN === 0;
    }

    let bucket = this.buckets.get(input.key);
    if (bucket === undefined && this.buckets.size < this.maxKeys) {
      bucket = {
        meta: input.meta,
        count: 0,
        fullCount: 0,
        histogram: new LatencyHistogram(),
      };
      this.buckets.set(input.key, bucket);
    }
    if (bucket !== undefined) {
      bucket.count += 1;
      if (emitFull) bucket.fullCount += 1;
      bucket.histogram.record(input.elapsedMs);
    } else {
      if (this.overflow === null) {
        this.overflow = {
          count: 0,
          fullCount: 0,
          histogram: new LatencyHistogram(),
        };
      }
      this.overflow.count += 1;
      if (emitFull) this.overflow.fullCount += 1;
      this.overflow.histogram.record(input.elapsedMs);
    }

    return emitFull;
  }

  flush(): void {
    this.clearTimer();
    const windowStart = this.windowStartIso;
    this.windowStartedAt = null;
    this.windowStartIso = null;
    if (windowStart === null || (this.buckets.size === 0 && this.overflow === null)) {
      this.buckets.clear();
      this.overflow = null;
      this.fullFailuresSeen.clear();
      return;
    }
    const windowEnd = this.iso();
    const entries = [...this.buckets.values()];
    const overflow = this.overflow;
    this.buckets.clear();
    this.overflow = null;
    this.fullFailuresSeen.clear();

    for (const bucket of entries) {
      // Emit a summary only when at least one trace was folded into it; a single-trace bucket
      // already wrote its complete frame, avoiding duplicate lines for sparse keys.
      if (bucket.count <= bucket.fullCount) continue;
      this.onFlush({
        windowStart,
        windowEnd,
        meta: bucket.meta,
        overflow: false,
        count: bucket.count,
        fullCount: bucket.fullCount,
        p50Ms: bucket.histogram.quantile(0.5),
        p90Ms: bucket.histogram.quantile(0.9),
        maxMs: bucket.histogram.maxMs,
      });
    }
    if (overflow !== null && overflow.count > overflow.fullCount) {
      this.onFlush({
        windowStart,
        windowEnd,
        meta: null,
        overflow: true,
        count: overflow.count,
        fullCount: overflow.fullCount,
        p50Ms: overflow.histogram.quantile(0.5),
        p90Ms: overflow.histogram.quantile(0.9),
        maxMs: overflow.histogram.maxMs,
      });
    }
  }

  private scheduleTimer(): void {
    if (this.timer !== undefined) return;
    // Unreferenced window timer ensures summarized minutes flush on schedule without blocking exit.
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.flush();
    }, this.windowMs);
    this.timer.unref();
  }

  private clearTimer(): void {
    if (this.timer === undefined) return;
    clearTimeout(this.timer);
    this.timer = undefined;
  }
}
