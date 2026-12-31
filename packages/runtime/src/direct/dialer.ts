import { MAX_FRAME_BYTES } from '../../../contracts/src/protocol/bounds.ts';
import type { DirectEndpoint } from '../../../contracts/src/protocol/direct.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import type { Audit } from '../broker/audit.ts';
import type { NodeConfig } from '../config/node.ts';
import { wireLogger } from '../logger.ts';
import {
  DirectConnection,
  type DirectConnectionTiming,
  dialDirectTls,
} from './connection.ts';
import type { DirectIdentity } from './identity.ts';
import { isInLocalSubnet, type LocalInterface } from './network.ts';
import type { DirectFleetSyncBridge, DirectPeerLane } from './peer-lane.ts';
import type {
  DirectEndpointSource,
  DirectPeersCache,
  PeerCandidate,
} from './peers-cache.ts';

/** Short head-start given to the canonical initiator (`localNodeId < peerId`) to avoid dual-dial races. */
const NON_CANONICAL_DIAL_HEADSTART_MS = 150;

export interface DirectOutboundDialerDeps {
  readonly getConfig: () => NodeConfig;
  readonly identity: DirectIdentity;
  readonly cache: DirectPeersCache;
  readonly peerPins: ReadonlyMap<NodeId, string>;
  readonly getLane: (peerId: NodeId) => DirectPeerLane | undefined;
  readonly ensureLane: (peerId: NodeId) => DirectPeerLane;
  readonly readInterfaces: (allowLoopback: boolean) => readonly LocalInterface[];
  readonly isOwnListeningEndpoint: (ep: DirectEndpoint) => boolean;
  readonly isStopped: () => boolean;
  readonly fleet: DirectFleetSyncBridge;
  readonly audit?: Audit;
  readonly timing?: DirectConnectionTiming;
  readonly onHandshakeStart: (
    conn: DirectConnection,
    peerId: NodeId,
    certSha256: string,
  ) => void;
  readonly onHandshakeEnd: (conn: DirectConnection) => void;
  readonly onPeerReady: (
    peerId: NodeId,
    endpoint: DirectEndpoint,
    source: DirectEndpointSource,
  ) => void;
  readonly onPeerError: (peerId: NodeId, reason: string) => void;
}

/**
 * Event-driven outbound mTLS dialer with a single earliest-deadline backoff timer
 * (zero periodic sweep loop). Counts pre-hello disconnects as dial failures so rejected
 * peers back off exponentially instead of redialing in a tight loop.
 */
export class DirectOutboundDialer {
  private readonly dialing = new Set<NodeId>();
  private readonly delayedDials = new Map<NodeId, ReturnType<typeof setTimeout>>();
  private retryTimer: ReturnType<typeof setTimeout> | undefined;

  constructor(private readonly deps: DirectOutboundDialerDeps) {}

  isDialing(peerId: NodeId): boolean {
    return this.dialing.has(peerId);
  }

  /** Evaluates every known pinned peer and arms the single earliest backoff timer if any peer waits. */
  triggerAll(): void {
    if (this.deps.isStopped()) return;
    for (const peerId of this.deps.peerPins.keys()) {
      this.maybeDialPeer(peerId);
    }
    this.scheduleNextRetryTimer();
  }

  /** Attempts to dial a single peer immediately (or after the non-canonical head-start). */
  maybeDialPeer(peerId: NodeId): void {
    if (this.deps.isStopped() || this.dialing.has(peerId)) return;
    if (this.deps.getLane(peerId)?.ready) return;
    if (!this.deps.peerPins.has(peerId)) return;
    if (this.deps.cache.backoffRemainingMs(peerId) > 0) return;

    if (this.deps.cache.candidates(peerId).length === 0) return;

    const config = this.deps.getConfig();
    if (config.nodeId > peerId && !this.delayedDials.has(peerId)) {
      const timer = setTimeout(() => {
        this.delayedDials.delete(peerId);
        this.startPeerDial(peerId);
      }, NON_CANONICAL_DIAL_HEADSTART_MS);
      timer.unref();
      this.delayedDials.set(peerId, timer);
      return;
    }
    if (this.delayedDials.has(peerId)) return;
    this.startPeerDial(peerId);
  }

  /** Arms ONE timer to the earliest backoff deadline across all waiting peers (zero idle polling). */
  scheduleNextRetryTimer(): void {
    if (this.retryTimer !== undefined) {
      clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
    }
    if (this.deps.isStopped()) return;
    const now = performance.now();
    let earliestMs = Number.POSITIVE_INFINITY;
    for (const peerId of this.deps.peerPins.keys()) {
      if (this.dialing.has(peerId) || this.delayedDials.has(peerId)) continue;
      if (this.deps.getLane(peerId)?.ready) continue;
      if (this.deps.cache.candidates(peerId).length === 0) continue;
      const wait = this.deps.cache.backoffRemainingMs(peerId, now);
      if (wait > 0 && wait < earliestMs) earliestMs = wait;
    }
    if (!Number.isFinite(earliestMs)) return;
    this.retryTimer = setTimeout(
      () => {
        this.retryTimer = undefined;
        this.triggerAll();
      },
      Math.max(10, Math.ceil(earliestMs)),
    );
    this.retryTimer.unref();
  }

  /** Cancels the shared retry timer and any pending non-canonical dial timers. */
  stop(): void {
    if (this.retryTimer !== undefined) {
      clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
    }
    for (const timer of this.delayedDials.values()) clearTimeout(timer);
    this.delayedDials.clear();
  }

  private startPeerDial(peerId: NodeId): void {
    if (this.deps.isStopped() || this.dialing.has(peerId)) return;
    if (this.deps.getLane(peerId)?.ready) return;
    const expectedPin = this.deps.peerPins.get(peerId);
    if (expectedPin === undefined) return;
    if (this.deps.cache.backoffRemainingMs(peerId) > 0) {
      this.scheduleNextRetryTimer();
      return;
    }
    const candidates = this.deps.cache.candidates(peerId);
    if (candidates.length === 0) return;
    const config = this.deps.getConfig();
    const localIfaces = this.deps.readInterfaces(config.direct.allowLoopback);
    const reachable = candidates.filter(
      ({ endpoint }) =>
        !this.deps.isOwnListeningEndpoint(endpoint) &&
        isInLocalSubnet(endpoint.host, localIfaces, config.direct.allowLoopback),
    );
    if (reachable.length === 0) {
      this.deps.onPeerError(peerId, 'no hinted endpoint in local interface subnet');
      return;
    }

    this.dialing.add(peerId);
    void this.dialEndpoints(peerId, expectedPin, reachable).finally(() => {
      this.dialing.delete(peerId);
      this.scheduleNextRetryTimer();
    });
  }

  private async dialEndpoints(
    peerId: NodeId,
    expectedPin: string,
    candidates: readonly PeerCandidate[],
  ): Promise<void> {
    const config = this.deps.getConfig();
    let failure = 'unreachable';
    for (const { endpoint: ep, source } of candidates) {
      if (this.deps.isStopped() || this.deps.getLane(peerId)?.ready) return;
      const result = await dialDirectTls({
        host: ep.host,
        port: ep.port,
        cert: this.deps.identity.cert,
        key: this.deps.identity.key,
        expectedServerSha256: expectedPin,
        timeoutMs: this.deps.timing?.handshakeTimeoutMs,
      });
      if (!result.ok) {
        failure = result.reason;
        if (result.reason === 'server-cert-mismatch') {
          this.deps.audit?.write({
            kind: 'direct-connect-refused',
            node: config.nodeId,
            remoteAddress: ep.host,
            reason: 'unknown-cert',
            certPrefix: result.certPrefix,
            detail: `direct peer '${peerId}' presented wrong server certificate`,
          });
        }
        continue;
      }
      if (this.deps.isStopped() || this.deps.peerPins.get(peerId) !== result.certSha256) {
        result.socket.destroy();
        return;
      }
      const lane = this.deps.ensureLane(peerId);
      const conn = new DirectConnection(
        crypto.randomUUID(),
        peerId,
        'outbound',
        result.certSha256,
        result.socket,
        {
          localNodeId: config.nodeId,
          localServes: () => this.deps.getConfig().serves,
          localFleetSerial: () => this.deps.fleet.currentSerial(),
          hasActiveWork: () => lane.hasActiveWorkFor(conn),
          onReady: (readyConn) => {
            this.deps.onHandshakeEnd(readyConn);
            if (
              this.deps.isStopped() ||
              !this.deps.getConfig().direct.enabled ||
              this.deps.peerPins.get(peerId) !== readyConn.verifiedCertSha256
            ) {
              readyConn.close('peer-cert-revoked-during-handshake');
              return;
            }
            this.deps.cache.recordSuccess(peerId);
            this.deps.onPeerReady(peerId, ep, source);
            void lane.attachConnection(readyConn);
          },
          onFrame: (activeConn, frame) => lane.handleFrame(activeConn, frame),
          onClose: (closedConn, reason) => {
            this.deps.onHandshakeEnd(closedConn);
            if (
              !closedConn.everReady &&
              !this.deps.isStopped() &&
              this.deps.peerPins.has(peerId)
            ) {
              // Count pre-hello rejection (e.g. server rejected our client cert) as a dial failure
              // so exponential backoff applies instead of redialing tightly forever.
              this.deps.onPeerError(peerId, reason);
              this.deps.cache.recordFailure(peerId);
              this.scheduleNextRetryTimer();
            }
            lane.handleConnectionClosed(closedConn, reason);
          },
          timing: this.deps.timing,
        },
        MAX_FRAME_BYTES,
      );
      this.deps.onHandshakeStart(conn, peerId, result.certSha256);
      return;
    }

    this.deps.onPeerError(peerId, failure);
    this.deps.cache.recordFailure(peerId);
    wireLogger.debug('[wire:direct] dial attempt failed', {
      peer: peerId,
      failure,
    });
  }
}
