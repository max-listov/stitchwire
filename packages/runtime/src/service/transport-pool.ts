import type {
  UnixClientRequestOptions,
  UnixClientTransport,
  UnixClientTransportConfig,
} from 'stitchkit/server';
import { SERVICE_MAX_INFLIGHT } from '../../../contracts/src/service/contracts.ts';

type PooledFetch = ReturnType<UnixClientTransport['withOptions']>;

export type PooledRequestLimits =
  | {
      responseKind: 'unary';
      maxRequestBytes: number;
      maxResponseBytes: number;
      headersTimeoutMs: number;
    }
  | {
      responseKind: 'stream';
      maxRequestBytes: number;
      headersTimeoutMs: number;
    };

/**
 * Cap per-transport cached `withOptions()` fetch wrappers so unusual dynamic timeout/limit
 * cardinality cannot grow memory without bound while static service descriptors hit in O(1).
 */
const MAX_CACHED_FETCH_VARIANTS = 64;

/** What tells one socket file from another that took its path. */
type SocketFile = { dev: number; ino: number; ctimeMs: number };

type PooledTransport = {
  /** Bound Unix socket path served by this pooled transport. */
  socketPath: string;
  /** Shared StitchKit Unix HTTP client transport reused across concurrent calls. */
  transport: UnixClientTransport;
  /** Cached `transport.withOptions(...)` wrappers sharing `transport`'s keep-alive pool. */
  fetchByLimits: Map<string, PooledFetch>;
  /** Active unary calls and open streams currently executing on this transport. */
  inFlight: number;
  /**
   * Marked true once evicted from `pool` so no future call reuses this transport; closed as
   * soon as `inFlight` reaches zero, or immediately when force-closed on security refusal or drain.
   */
  retired: boolean;
};

/**
 * Process-wide pool of owner Unix transports with non-disruptive retirement.
 *
 * One transport (and its underlying keep-alive connection pool) is shared across all unary and
 * streaming operations targeting the same `(socketPath, policyEdition)`, applying per-operation
 * size/timeout/body-mode bounds via `transport.withOptions(...)`. Policy replacements, a
 * replaced socket file, and connect errors retire transports without aborting active unary calls or long
 * streams; security refusals and executor drain force-close immediately.
 */
export class UnixTransportPool {
  private readonly pool = new Map<string, PooledTransport>();
  /**
   * Evicted transports still draining in-flight unary calls or active streams after non-disruptive
   * retirement. Retained until their last active call releases so `closeAll()` can force-close
   * every remaining transport on shutdown and security refusals can immediately sever them.
   */
  private readonly retired = new Set<PooledTransport>();
  /**
   * The socket file last verified via `lstat` at each bound socket path. Another file there or a
   * private-endpoint refusal retires all pooled transports for that path. Linux gives a new file the
   * inode number of one just removed, so the time of the last status change is a part of the identity.
   */
  private readonly socketFiles = new Map<string, SocketFile>();

  /** Terminal flag set by `closeAll()` so post-shutdown calls can never resurrect pooled transports. */
  private closed = false;

  constructor(
    private readonly create: (config: UnixClientTransportConfig) => UnixClientTransport,
  ) {}

  private retireEntry(key: string, entry: PooledTransport, forceClose: boolean): void {
    if (this.pool.get(key) === entry) this.pool.delete(key);
    entry.retired = true;
    if (forceClose || entry.inFlight === 0) {
      this.retired.delete(entry);
      entry.fetchByLimits.clear();
      void entry.transport.close();
      return;
    }
    this.retired.add(entry);
  }

  /** Record the verified file at `socketPath`, retiring prior transports if it is another one. */
  observeSocket(socketPath: string, { dev, ino, ctimeMs }: SocketFile): void {
    const previous = this.socketFiles.get(socketPath);
    if (
      previous !== undefined &&
      (previous.dev !== dev || previous.ino !== ino || previous.ctimeMs !== ctimeMs)
    ) {
      // Socket path resolved to a different file (for example after an owner restart/rebind);
      // retire pooled transports for this path non-disruptively before dialing the replacement.
      this.retireSocket(socketPath, false);
    }
    this.socketFiles.set(socketPath, { dev, ino, ctimeMs });
  }

  retireSocket(socketPath: string, forceClose: boolean): void {
    this.socketFiles.delete(socketPath);
    for (const [key, entry] of [...this.pool.entries()]) {
      if (entry.socketPath !== socketPath) continue;
      this.retireEntry(key, entry, forceClose);
    }
    if (forceClose) {
      // Security refusal (for example world-writable socket permissions) must also sever already-retired
      // transports still draining active calls on the insecure socket path.
      for (const entry of [...this.retired]) {
        if (entry.socketPath !== socketPath) continue;
        this.retired.delete(entry);
        entry.fetchByLimits.clear();
        void entry.transport.close();
      }
    }
  }

  retireAll(): void {
    this.socketFiles.clear();
    for (const [key, entry] of [...this.pool.entries()]) {
      this.retireEntry(key, entry, false);
    }
  }

  async closeAll(): Promise<void> {
    this.closed = true;
    this.socketFiles.clear();
    const toClose = new Set<PooledTransport>();
    for (const [key, entry] of [...this.pool.entries()]) {
      this.pool.delete(key);
      entry.retired = true;
      entry.fetchByLimits.clear();
      toClose.add(entry);
    }
    for (const entry of this.retired) {
      entry.retired = true;
      entry.fetchByLimits.clear();
      toClose.add(entry);
    }
    this.retired.clear();
    if (toClose.size > 0) {
      await Promise.allSettled([...toClose].map((entry) => entry.transport.close()));
    }
  }

  acquire(
    socketPath: string,
    edition: number,
    limits: PooledRequestLimits,
  ): { fetch: PooledFetch; release: () => void } {
    if (this.closed) {
      throw new Error('UnixTransportPool is closed');
    }
    const key = `${socketPath}\0${edition}`;
    let entry = this.pool.get(key);
    if (entry === undefined || entry.retired || entry.transport.closed) {
      const transport = this.create({
        socketPath,
        // Defense-in-depth at connection dial time alongside `isPrivateUnixEndpoint`, which also
        // enforces group-gid and parent-directory privacy on every dispatch.
        rejectWorldAccessible: true,
        // Pooled transport serves up to `SERVICE_MAX_INFLIGHT` concurrent unary calls and
        // `SERVICE_MAX_INFLIGHT` concurrent open streams without exhausting Unix connections;
        // per-socket concurrency stays enforced by `ServiceExecutor`'s separate `SocketCeiling`s.
        maxConnections: SERVICE_MAX_INFLIGHT * 2,
        maxHeaderBytes: 8192,
        maxRedirects: 0,
      });
      entry = {
        socketPath,
        transport,
        fetchByLimits: new Map(),
        inFlight: 0,
        retired: false,
      };
      this.pool.set(key, entry);
    }
    const limitKey =
      limits.responseKind === 'stream'
        ? `stream\0${limits.maxRequestBytes}\0${limits.headersTimeoutMs}`
        : `unary\0${limits.maxRequestBytes}\0${limits.maxResponseBytes}\0${limits.headersTimeoutMs}`;
    let fetch = entry.fetchByLimits.get(limitKey);
    if (fetch === undefined) {
      const requestOptions: UnixClientRequestOptions =
        limits.responseKind === 'stream'
          ? {
              maxRequestBytes: limits.maxRequestBytes,
              headersTimeoutMs: limits.headersTimeoutMs,
              responseBodyMode: 'streaming',
            }
          : {
              maxRequestBytes: limits.maxRequestBytes,
              maxResponseBytes: limits.maxResponseBytes,
              headersTimeoutMs: limits.headersTimeoutMs,
              responseBodyMode: 'bounded',
            };
      fetch = entry.transport.withOptions(requestOptions);
      if (entry.fetchByLimits.size < MAX_CACHED_FETCH_VARIANTS) {
        entry.fetchByLimits.set(limitKey, fetch);
      }
    }
    entry.inFlight += 1;
    const held = entry;
    let released = false;
    return {
      fetch,
      release: () => {
        if (released) return;
        released = true;
        held.inFlight -= 1;
        if (held.retired && held.inFlight === 0) {
          this.retired.delete(held);
          held.fetchByLimits.clear();
          void held.transport.close();
        }
      },
    };
  }
}
