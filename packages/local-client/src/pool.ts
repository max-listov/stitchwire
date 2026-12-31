import { createWireClient, type WireClient } from './client.ts';
import type { WireClientOptions } from './options.ts';
import { defaultWireSocketPath } from './paths.ts';

/** Default idle duration after which an unpinned pooled client is closed and evicted (60 s). */
export const DEFAULT_WIRE_CLIENT_POOL_IDLE_MS = 60_000;

export interface WireClientPoolOptions {
  /** Shared options merged with `{ socketPath }` when constructing a new client. */
  readonly clientOptions?: Omit<WireClientOptions, 'socketPath'>;
  /** Optional custom factory (for tests or wrapping clients with `withServiceCallQueue`). */
  readonly createClient?: (options: WireClientOptions) => WireClient;
  /**
   * Milliseconds an unused leased client stays warm before closing automatically.
   * Defaults to `60_000`. Set to `null` or `0` to keep clients open until `close()`.
   */
  readonly idleCloseMs?: number | null;
}

export interface WireClientPoolLease {
  readonly client: WireClient;
  /** Idempotent release; must be called in `finally` once the caller is done with the lease. */
  readonly release: () => void;
}

export interface WireClientPoolStats {
  readonly activeSockets: number;
  readonly createdCount: number;
  readonly reusedCount: number;
}

export interface WireClientPool {
  /**
   * Acquires a shared `WireClient` lease for `socketPath` (defaults to `defaultWireSocketPath()`).
   * Call `release()` in a `finally` block so the client can be closed once idle.
   */
  acquire(socketPath?: string): WireClientPoolLease;
  /**
   * Returns a long-lived shared `WireClient` for `socketPath`, pinned against idle eviction until
   * `close(socketPath?)` is called.
   */
  get(socketPath?: string): WireClient;
  /** Closes and evicts one pooled client (by `socketPath`) or every client in the pool. */
  close(socketPath?: string): Promise<void>;
  /** Snapshot of pool counters for diagnostics and tests. */
  stats(): WireClientPoolStats;
}

interface PoolEntry {
  readonly client: WireClient;
  readonly closeRaw: () => void;
  inFlight: number;
  pinned: boolean;
  closed: boolean;
  idleTimer: ReturnType<typeof setTimeout> | null;
}

/**
 * Maintains one shared `WireClient` per Unix socket path so callers reuse one admission budget
 * instead of opening duplicate clients per request. Supports both lease-based idle eviction
 * (`acquire()`) and long-lived process-wide clients (`get()`). If a holder closes a shared client
 * directly, the pool evicts that closed entry immediately so subsequent callers receive a live
 * client.
 */
export function createWireClientPool(
  options: WireClientPoolOptions = {},
): WireClientPool {
  const factory = options.createClient ?? createWireClient;
  const rawIdle = options.idleCloseMs;
  const idleCloseMs =
    rawIdle === null
      ? 0
      : rawIdle === undefined
        ? DEFAULT_WIRE_CLIENT_POOL_IDLE_MS
        : rawIdle;
  if (!Number.isFinite(idleCloseMs) || idleCloseMs < 0) {
    throw new RangeError('idleCloseMs must be null or a non-negative finite number');
  }

  const entries = new Map<string, PoolEntry>();
  let createdCount = 0;
  let reusedCount = 0;

  const evictEntry = (socketPath: string, entry: PoolEntry): void => {
    if (entries.get(socketPath) === entry) {
      entries.delete(socketPath);
    }
    if (entry.idleTimer !== null) {
      clearTimeout(entry.idleTimer);
      entry.idleTimer = null;
    }
    if (!entry.closed) {
      entry.closed = true;
      entry.closeRaw();
    }
  };

  const getOrCreate = (socketPath: string): PoolEntry => {
    let entry = entries.get(socketPath);
    if (entry === undefined || entry.closed) {
      const rawClient = factory({ ...options.clientOptions, socketPath });
      const closeRaw = rawClient.close.bind(rawClient);
      let createdEntry: PoolEntry | undefined;
      const closeAndEvict = (): void => {
        if (createdEntry !== undefined) {
          evictEntry(socketPath, createdEntry);
        } else {
          closeRaw();
        }
      };
      const wrappedClient: WireClient = {
        ...rawClient,
        close: closeAndEvict,
        [Symbol.dispose]: closeAndEvict,
      };
      createdEntry = {
        client: wrappedClient,
        closeRaw,
        inFlight: 0,
        pinned: false,
        closed: false,
        idleTimer: null,
      };
      entry = createdEntry;
      entries.set(socketPath, entry);
      createdCount += 1;
    } else {
      reusedCount += 1;
      if (entry.idleTimer !== null) {
        clearTimeout(entry.idleTimer);
        entry.idleTimer = null;
      }
    }
    return entry;
  };

  const scheduleIdleClose = (socketPath: string, entry: PoolEntry): void => {
    if (idleCloseMs <= 0 || entry.pinned || entry.closed || entry.inFlight > 0) return;
    if (entries.get(socketPath) !== entry) return;
    // Unreferenced timer keeps warm sockets alive across bursts without blocking process exit.
    entry.idleTimer = setTimeout(() => {
      if (
        !entry.pinned &&
        !entry.closed &&
        entry.inFlight === 0 &&
        entries.get(socketPath) === entry
      ) {
        evictEntry(socketPath, entry);
      }
    }, idleCloseMs);
    entry.idleTimer.unref();
  };

  return {
    acquire(socketPath = defaultWireSocketPath()): WireClientPoolLease {
      const entry = getOrCreate(socketPath);
      entry.inFlight += 1;
      let released = false;
      return {
        client: entry.client,
        release: () => {
          if (released) return;
          released = true;
          entry.inFlight = Math.max(0, entry.inFlight - 1);
          if (entry.inFlight === 0) {
            scheduleIdleClose(socketPath, entry);
          }
        },
      };
    },
    get(socketPath = defaultWireSocketPath()): WireClient {
      const entry = getOrCreate(socketPath);
      entry.pinned = true;
      return entry.client;
    },
    async close(socketPath?: string): Promise<void> {
      if (socketPath !== undefined) {
        const entry = entries.get(socketPath);
        if (entry === undefined) return;
        await Promise.resolve(evictEntry(socketPath, entry));
        return;
      }
      const all = [...entries.entries()];
      entries.clear();
      await Promise.allSettled(
        all.map(([path, entry]) => Promise.resolve(evictEntry(path, entry))),
      );
    },
    stats(): WireClientPoolStats {
      return {
        activeSockets: entries.size,
        createdCount,
        reusedCount,
      };
    },
  };
}
