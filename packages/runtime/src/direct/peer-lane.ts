import type { BoundedAdmission } from 'stitchkit/application';
import type { LocalStreamRequest } from '../../../contracts/src/door/requests.ts';
import type { FleetBundle } from '../../../contracts/src/fleet/bundle.ts';
import { transportFailure } from '../../../contracts/src/protocol/failure.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import {
  type CallerProcess,
  type ServiceCall,
  type ServiceOutcome,
  serviceFailure,
} from '../../../contracts/src/service/contracts.ts';
import type { ServicePolicy } from '../../../contracts/src/service/policy-schema.ts';
import type { Audit } from '../broker/audit.ts';
import type { NodeConfig } from '../config/node.ts';
import type { ExecutionAdmission } from '../node/admission.ts';
import type {
  SshCallerCallbacks,
  SshCallerOpenRequest,
  SshCallerOpenResult,
} from '../node/ssh-caller.ts';
import type { SshTargetManager } from '../node/ssh-target.ts';
import type { StreamConsumerEvent } from '../node/stream-consumer.ts';
import type { ServiceExecutor } from '../service/executor.ts';
import type { TraceService } from '../service/trace.ts';
import type { DirectConnection } from './connection.ts';
import type { DirectFrame } from './framing.ts';
import { DirectSession } from './peer-session.ts';

export interface DirectFleetSyncBridge {
  currentSerial(): number | null;
  bundleForPeer(peerId: NodeId): FleetBundle | null;
  adoptPeerBundle(bundle: unknown, peerId: NodeId): boolean;
}

export interface DirectPeerLaneDeps {
  readonly peerNodeId: NodeId;
  readonly getConfig: () => NodeConfig;
  readonly serviceExecutor: ServiceExecutor;
  readonly streamAdmission: ExecutionAdmission;
  readonly streamConsumerSlots: BoundedAdmission;
  readonly sshTargets: SshTargetManager;
  readonly fleet: DirectFleetSyncBridge;
  readonly audit?: Audit;
  readonly traceService?: TraceService;
  readonly onAvailabilityChange: () => void;
  readonly onDirectRtt?: (peerId: NodeId, rttMs: number) => void;
  readonly onConnectionLost?: (peerId: NodeId, reason: string) => void;
}

/**
 * Coordinates direct mTLS connections to one peer (`direct:<peerNodeId>`).
 *
 * All in-flight calls, streams, and SSH sessions live inside connection-scoped `DirectSession`
 * instances bound 1:1 to their `DirectConnection`, so replacing a connection never orphans work
 * on the old socket and closing any socket tears down strictly its own work.
 */
export class DirectPeerLane {
  readonly id: string;
  private primary: DirectSession | null = null;
  private readonly sessions = new Map<DirectConnection, DirectSession>();
  private _lastRttMs: number | null = null;
  private _peerFleetSerial: number | null = null;
  private _peerServes = false;

  constructor(private readonly deps: DirectPeerLaneDeps) {
    this.id = `direct:${deps.peerNodeId}`;
  }

  get ready(): boolean {
    return this.primary?.conn.ready === true;
  }

  get serves(): boolean {
    return this.ready && this._peerServes;
  }

  get lastRttMs(): number | null {
    return this._lastRttMs ?? this.primary?.conn.lastRttMs ?? null;
  }

  get peerFleetSerial(): number | null {
    return this._peerFleetSerial;
  }

  hasActiveWorkFor(conn: DirectConnection): boolean {
    return this.sessions.get(conn)?.hasActiveWork() === true;
  }

  /**
   * Attaches a newly hello-authenticated direct connection, creating its own `DirectSession`.
   * Before refusing a non-canonical connection in favor of an existing canonical one, probes the
   * existing socket so a returning peer after a silent drop replaces a dead socket immediately.
   */
  async attachConnection(conn: DirectConnection): Promise<void> {
    if (conn.closed) return;
    const session = this.ensureSession(conn);
    const localNodeId = this.deps.getConfig().nodeId;
    const hello = conn.peerHello;

    const existing = this.primary;
    if (existing !== null && !existing.conn.closed && existing.conn !== conn) {
      const canonicalDirection: 'outbound' | 'inbound' =
        localNodeId < this.deps.peerNodeId ? 'outbound' : 'inbound';
      if (
        conn.direction === existing.conn.direction ||
        conn.direction === canonicalDirection
      ) {
        this.promotePrimary(session, hello);
        existing.conn.retire();
        return;
      }

      // Opposite-direction connect while canonical exists: verify existing is genuinely alive
      // before rejecting a returning peer whose previous socket died silently without FIN/RST.
      const existingAlive = await existing.conn.probeLiveness();
      if (conn.closed) return;
      if (!existingAlive || existing.conn.closed) {
        this.promotePrimary(session, hello);
        existing.conn.close('replaced-by-returning-peer');
        return;
      }
      session.conn.retire();
      return;
    }

    this.promotePrimary(session, hello);
  }

  handleFrame(conn: DirectConnection, frame: DirectFrame): void {
    this.sessions.get(conn)?.handleFrame(frame);
  }

  handleConnectionClosed(conn: DirectConnection, reason: string): void {
    const session = this.sessions.get(conn);
    this.sessions.delete(conn);
    // Always tear down work owned by THIS closed connection, whether primary or draining.
    session?.dispose();

    if (this.primary === null || this.primary.conn !== conn) return;
    this.primary = null;
    this._peerServes = false;

    this.deps.audit?.write({
      kind: 'direct-disconnect',
      node: this.deps.getConfig().nodeId,
      peer: this.deps.peerNodeId,
      direction: conn.direction,
      reason,
    });

    this.deps.onConnectionLost?.(this.deps.peerNodeId, reason);
    this.deps.onAvailabilityChange();
  }

  async ensureAlive(timeoutMs?: number): Promise<boolean> {
    const conn = this.primary?.conn;
    if (conn === undefined || !conn.ready) return false;
    return conn.probeBeforeDispatch(timeoutMs);
  }

  invokeService(
    request: ServiceCall,
    signal?: AbortSignal,
    callerProcess?: CallerProcess,
    invocationId?: string,
  ): Promise<ServiceOutcome> {
    const session = this.primary;
    if (session === null || !session.conn.ready) {
      return Promise.resolve(
        serviceFailure('unavailable', 'not-dispatched', 'no-connected-lane'),
      );
    }
    return session.invokeService(request, signal, callerProcess, invocationId);
  }

  openStream(
    request: LocalStreamRequest,
    callerProcess?: CallerProcess,
  ): AsyncIterableIterator<StreamConsumerEvent> {
    const session = this.primary;
    if (session === null || !session.conn.ready) {
      return (async function* (): AsyncIterableIterator<StreamConsumerEvent> {
        yield {
          streamId: crypto.randomUUID(),
          from: request.to,
          ...transportFailure('no-connected-lane', 'direct lane is not ready'),
          reason: 'disconnect',
        };
      })();
    }
    return session.openStream(request, callerProcess);
  }

  openSsh(
    request: SshCallerOpenRequest,
    callbacks: SshCallerCallbacks,
  ): Promise<SshCallerOpenResult> {
    const session = this.primary;
    if (session === null || !session.conn.ready) {
      return Promise.resolve({
        ok: false,
        refused: transportFailure('no-connected-lane', 'direct lane is not ready'),
      });
    }
    return session.openSsh(request, callbacks);
  }

  revokeDisallowed(
    servicePolicy: ServicePolicy,
    nextSshCallers: readonly NodeId[],
  ): void {
    for (const session of [...this.sessions.values()]) {
      session.revokeDisallowed(servicePolicy, nextSshCallers);
    }
  }

  disconnect(reason: string): void {
    for (const conn of [...this.sessions.keys()]) {
      conn.close(reason);
    }
  }

  async stopProducers(): Promise<void> {
    await Promise.all(
      [...this.sessions.values()].map((session) => session.stopProducers()),
    );
  }

  pushFleetUpdate(): void {
    const conn = this.primary?.conn;
    if (conn?.ready) this.syncFleetEdition(conn);
  }

  private ensureSession(conn: DirectConnection): DirectSession {
    let session = this.sessions.get(conn);
    if (session === undefined) {
      session = new DirectSession({
        conn,
        peerNodeId: this.deps.peerNodeId,
        auditLaneId: this.id,
        getConfig: this.deps.getConfig,
        serviceExecutor: this.deps.serviceExecutor,
        streamAdmission: this.deps.streamAdmission,
        streamConsumerSlots: this.deps.streamConsumerSlots,
        sshTargets: this.deps.sshTargets,
        fleet: this.deps.fleet,
        audit: this.deps.audit,
        traceService: this.deps.traceService,
        onDirectRtt: (target, rttMs) => {
          this._lastRttMs = rttMs;
          this.deps.onDirectRtt?.(target, rttMs);
        },
        onPeerFleetSerial: (serial) => {
          if (serial !== null) {
            this._peerFleetSerial = Math.max(this._peerFleetSerial ?? 0, serial);
          }
        },
      });
      this.sessions.set(conn, session);
    }
    return session;
  }

  private promotePrimary(
    session: DirectSession,
    hello: DirectConnection['peerHello'],
  ): void {
    if (hello !== null) {
      this._peerFleetSerial = hello.fleetSerial;
      this._peerServes = hello.serves;
    }
    this.primary = session;
    this.deps.audit?.write({
      kind: 'direct-connect',
      node: this.deps.getConfig().nodeId,
      peer: this.deps.peerNodeId,
      direction: session.conn.direction,
      remoteAddress: session.conn.remoteAddress,
      tlsVersion: session.conn.tlsVersion,
      fleetSerial: this._peerFleetSerial,
    });
    this.syncFleetEdition(session.conn);
    this.deps.onAvailabilityChange();
  }

  private syncFleetEdition(conn: DirectConnection): void {
    const localSerial = this.deps.fleet.currentSerial();
    const peerSerial = this._peerFleetSerial;
    if (localSerial === null) return;
    if (peerSerial !== null && localSerial <= peerSerial) return;
    const bundle = this.deps.fleet.bundleForPeer(this.deps.peerNodeId);
    if (bundle === null) return;
    conn.send('fleet:bundle', bundle, 'high');
  }
}
