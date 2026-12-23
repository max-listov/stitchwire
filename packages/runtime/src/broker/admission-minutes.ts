const MINUTE_MS = 60_000;
/** An hour is the widest window a reader may ask for, so nothing older is kept. */
const KEPT_MINUTES = 60;

/**
 * How many subscriptions were admitted in each recent minute. A lifetime counter cannot say whether
 * churn is happening now; this ring answers by window and is bounded by construction.
 */
export class AdmissionMinutes {
  private readonly counts = new Map<number, number>();

  /** Minutes held at the moment. */
  get size(): number {
    return this.counts.size;
  }

  record(now: number): void {
    const minute = Math.floor(now / MINUTE_MS);
    this.counts.set(minute, (this.counts.get(minute) ?? 0) + 1);
    for (const key of this.counts.keys())
      if (key <= minute - KEPT_MINUTES) this.counts.delete(key);
  }

  /** Admissions of the last `minutes`, the current one included, and how much time that covers. */
  within(minutes: number, now: number): { count: number; windowMs: number } {
    const oldest = Math.floor(now / MINUTE_MS) - (minutes - 1);
    let count = 0;
    for (const [key, value] of this.counts) if (key >= oldest) count += value;
    return { count, windowMs: now - oldest * MINUTE_MS };
  }
}
