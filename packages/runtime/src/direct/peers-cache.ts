import { existsSync, mkdirSync, readFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { writeFileAtomicSync } from 'stitchkit/files/atomic';
import { z } from 'zod';
import {
  type DirectEndpoint,
  DirectEndpointSchema,
  MAX_DIRECT_ENDPOINTS,
} from '../../../contracts/src/protocol/direct.ts';
import {
  type NodeId,
  NodeIdSchema,
  nowIso,
} from '../../../contracts/src/protocol/identity.ts';
import { wireLogger } from '../logger.ts';

const DirectPeersCacheFileSchema = z
  .object({
    version: z.literal(1),
    peers: z.record(
      NodeIdSchema,
      z
        .object({
          endpoints: z.array(DirectEndpointSchema).max(MAX_DIRECT_ENDPOINTS),
          updatedAt: z.string().max(64),
        })
        .strict(),
    ),
  })
  .strict();

export type DirectEndpointSource = 'broker' | 'cache' | 'mdns';

/** One place to dial, with who named it. */
export interface PeerCandidate {
  readonly endpoint: DirectEndpoint;
  readonly source: DirectEndpointSource;
}

interface CachedPeerEndpoints {
  readonly endpoints: readonly DirectEndpoint[];
  readonly source: DirectEndpointSource;
  readonly updatedAt: string;
}

/** Initial dial retry backoff after a failed direct connect attempt (ms). */
const INITIAL_DIAL_BACKOFF_MS = 1_000;
/**
 * How often a changed network answer may cut a dial backoff short. Anyone on the network can send
 * such answers, so without this floor a device that keeps changing its port would keep us dialing.
 */
const DISCOVERY_REDIAL_MIN_INTERVAL_MS = 5_000;
/** Ceiling on exponential dial backoff when a peer is unreachable on the current LAN (ms). */
const MAX_DIAL_BACKOFF_MS = 30_000;

interface DialBackoff {
  attempts: number;
  nextAllowedAtMs: number;
}

/**
 * Durable local cache (`0600`) of peer LAN routing hints learned from brokers, with the
 * place each peer was last discovered at on this network (in memory only, one per peer) and a
 * per-peer exponential dial backoff that resets on new hints or network changes.
 */
export class DirectPeersCache {
  private readonly entries = new Map<NodeId, CachedPeerEndpoints>();
  private readonly discovered = new Map<
    NodeId,
    { readonly endpoint: DirectEndpoint; readonly redialAtMs: number }
  >();
  private readonly backoffs = new Map<NodeId, DialBackoff>();

  constructor(private readonly filePath: string | null) {
    this.load();
  }

  private load(): void {
    if (this.filePath === null || !existsSync(this.filePath)) return;
    try {
      const parsed = DirectPeersCacheFileSchema.safeParse(
        JSON.parse(readFileSync(this.filePath, 'utf8')),
      );
      if (!parsed.success) return;
      for (const [nodeId, row] of Object.entries(parsed.data.peers)) {
        if (row.endpoints.length === 0) continue;
        this.entries.set(nodeId, {
          endpoints: row.endpoints,
          source: 'cache',
          updatedAt: row.updatedAt,
        });
      }
    } catch (error) {
      wireLogger.warn('[wire:direct] failed to read peers cache; starting empty', {
        path: this.filePath,
        error,
      });
    }
  }

  private persist(): void {
    if (this.filePath === null) return;
    try {
      mkdirSync(dirname(this.filePath), { recursive: true, mode: 0o700 });
      const peers: Record<string, { endpoints: DirectEndpoint[]; updatedAt: string }> =
        {};
      for (const [nodeId, entry] of this.entries) {
        if (entry.endpoints.length === 0) continue;
        peers[nodeId] = {
          endpoints: entry.endpoints.map((ep) => ({ host: ep.host, port: ep.port })),
          updatedAt: entry.updatedAt,
        };
      }
      writeFileAtomicSync(
        this.filePath,
        `${JSON.stringify({ version: 1, peers }, null, 2)}\n`,
        { mode: 0o600 },
      );
    } catch (error) {
      wireLogger.warn('[wire:direct] failed to persist peers cache', {
        path: this.filePath,
        error,
      });
    }
  }

  /** Every place to dial `nodeId` at: the one found on this network first, then the hinted ones. */
  candidates(nodeId: NodeId): readonly PeerCandidate[] {
    const found = this.discovered.get(nodeId)?.endpoint;
    const hinted = this.entries.get(nodeId);
    const rest = (hinted?.endpoints ?? [])
      .filter((ep) => ep.host !== found?.host || ep.port !== found.port)
      .map((endpoint) => ({ endpoint, source: hinted?.source ?? 'cache' }) as const);
    return found === undefined ? rest : [{ endpoint: found, source: 'mdns' }, ...rest];
  }

  /**
   * Remembers where `nodeId` answered on this network. It never replaces a hint of a broker and never
   * reaches the disk: a false answer can cost one dial to a wrong place and nothing else.
   * Returns `true` when the place is new.
   */
  discover(nodeId: NodeId, endpoint: DirectEndpoint, nowMs = performance.now()): boolean {
    const known = this.candidates(nodeId).some(
      (each) =>
        each.endpoint.host === endpoint.host && each.endpoint.port === endpoint.port,
    );
    if (known) return false;
    const redialAtMs =
      this.discovered.get(nodeId)?.redialAtMs ?? Number.NEGATIVE_INFINITY;
    const mayRedial = nowMs >= redialAtMs;
    if (mayRedial) this.backoffs.delete(nodeId);
    this.discovered.set(nodeId, {
      endpoint: { host: endpoint.host, port: endpoint.port },
      redialAtMs: mayRedial ? nowMs + DISCOVERY_REDIAL_MIN_INTERVAL_MS : redialAtMs,
    });
    return true;
  }

  /** On another network the places found on the old one mean nothing. */
  forgetDiscovered(): void {
    this.discovered.clear();
  }

  /**
   * Records fresh endpoints for `nodeId`. An empty array from a broker clear does NOT erase the
   * last known disk cache so offline dialing survives a peer briefly restarting its broker lane;
   * non-empty changed endpoints overwrite the cache and reset dial backoff immediately.
   */
  update(nodeId: NodeId, endpoints: readonly DirectEndpoint[]): boolean {
    if (endpoints.length === 0) return false;
    const prev = this.entries.get(nodeId);
    const same =
      prev !== undefined && JSON.stringify(prev.endpoints) === JSON.stringify(endpoints);
    const next: CachedPeerEndpoints = {
      endpoints: endpoints.map((ep) => ({ host: ep.host, port: ep.port })),
      source: 'broker',
      updatedAt: nowIso(),
    };
    this.entries.set(nodeId, next);
    if (!same) {
      this.backoffs.delete(nodeId);
      this.persist();
      return true;
    }
    return false;
  }

  /** Prunes cached hints for peers no longer present in the signed fleet table. */
  pruneTo(allowedPeers: ReadonlySet<NodeId>): void {
    let removed = false;
    for (const nodeId of [...this.discovered.keys()]) {
      if (!allowedPeers.has(nodeId)) this.discovered.delete(nodeId);
    }
    for (const nodeId of [...this.entries.keys()]) {
      if (!allowedPeers.has(nodeId)) {
        this.entries.delete(nodeId);
        this.backoffs.delete(nodeId);
        removed = true;
      }
    }
    if (removed) this.persist();
  }

  recordFailure(nodeId: NodeId, nowMs = performance.now()): number {
    const prev = this.backoffs.get(nodeId);
    const attempts = (prev?.attempts ?? 0) + 1;
    const delayMs = Math.min(
      MAX_DIAL_BACKOFF_MS,
      INITIAL_DIAL_BACKOFF_MS * 2 ** (attempts - 1),
    );
    this.backoffs.set(nodeId, { attempts, nextAllowedAtMs: nowMs + delayMs });
    return delayMs;
  }

  recordSuccess(nodeId: NodeId): void {
    this.backoffs.delete(nodeId);
  }

  resetAllBackoffs(): void {
    this.backoffs.clear();
  }

  backoffRemainingMs(nodeId: NodeId, nowMs = performance.now()): number {
    const entry = this.backoffs.get(nodeId);
    if (entry === undefined) return 0;
    return Math.max(0, entry.nextAllowedAtMs - nowMs);
  }
}
