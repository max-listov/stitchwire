import type { ServiceTrace } from './trace-schema.ts';

const MAX_COMPLETED_CALLER_KEYS = 512;

/**
 * Tracks per-invocation caller batch keys for `serviceTrace` so post-disconnect echoes
 * (`lane-result`/`door-result` arriving after `door-terminal`) are dropped without ever keying
 * on caller-supplied `traceId` (which may repeat across sequential or concurrent calls).
 */
export class CallerTraceKeyTracker<
  TBatch extends { isTarget: boolean; traceId: string },
> {
  /** Unbound `door-entry` batches keyed `caller:auto:<n>` awaiting a `requestId` or completion. */
  private readonly unboundDoorEntries = new Map<string, string[]>();
  /** Bounded FIFO set of completed invocation/request keys (`caller:inv:*` / `caller:req:*`). */
  private readonly completedKeys = new Set<string>();
  private autoSeq = 0;

  resolve(
    pending: Map<string, TBatch>,
    traceId: string,
    invocationId: string | undefined,
    requestId: string | undefined,
    phase: ServiceTrace['phase'],
  ): string | null {
    if (invocationId !== undefined) {
      const key = `caller:inv:${invocationId}`;
      return this.completedKeys.has(key) ? null : key;
    }
    if (phase === 'door-entry') {
      this.autoSeq += 1;
      const key = `caller:auto:${this.autoSeq}`;
      const queue = this.unboundDoorEntries.get(traceId);
      if (queue === undefined) this.unboundDoorEntries.set(traceId, [key]);
      else queue.push(key);
      return key;
    }
    if (requestId !== undefined) {
      const reqKey = `caller:req:${requestId}`;
      if (this.completedKeys.has(reqKey)) return null;
      if (pending.has(reqKey)) return reqKey;
      const queue = this.unboundDoorEntries.get(traceId);
      const unboundKey = queue?.shift();
      if (queue !== undefined && queue.length === 0)
        this.unboundDoorEntries.delete(traceId);
      if (unboundKey !== undefined) {
        const existing = pending.get(unboundKey);
        if (existing !== undefined) {
          pending.delete(unboundKey);
          pending.set(reqKey, existing);
        }
      }
      return reqKey;
    }
    const queue = this.unboundDoorEntries.get(traceId);
    const firstUnbound = queue?.[0];
    if (firstUnbound !== undefined) return firstUnbound;
    for (const [existingKey, existingBatch] of pending) {
      if (!existingBatch.isTarget && existingBatch.traceId === traceId) {
        return existingKey;
      }
    }
    this.autoSeq += 1;
    return `caller:auto:${this.autoSeq}`;
  }

  markTerminal(key: string): void {
    if (!key.startsWith('caller:inv:') && !key.startsWith('caller:req:')) return;
    if (this.completedKeys.size >= MAX_COMPLETED_CALLER_KEYS) {
      const oldest = this.completedKeys.values().next().value;
      if (oldest !== undefined) this.completedKeys.delete(oldest);
    }
    this.completedKeys.add(key);
  }

  onFlush(traceId: string, key: string): void {
    if (!key.startsWith('caller:auto:')) return;
    const queue = this.unboundDoorEntries.get(traceId);
    if (queue === undefined) return;
    const idx = queue.indexOf(key);
    if (idx !== -1) queue.splice(idx, 1);
    if (queue.length === 0) this.unboundDoorEntries.delete(traceId);
  }

  clearUnbound(): void {
    this.unboundDoorEntries.clear();
  }
}
