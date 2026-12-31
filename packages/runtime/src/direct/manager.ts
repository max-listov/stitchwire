import type { TLSSocket } from 'node:tls';
import type { BoundedAdmission } from 'stitchkit/application';
import { MAX_FRAME_BYTES } from '../../../contracts/src/protocol/bounds.ts';
import {
  type DirectEndpoint,
  type DirectPeerStatus,
  type DirectStatus,
  MAX_DIRECT_ENDPOINTS,
} from '../../../contracts/src/protocol/direct.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import type { ServicePolicy } from '../../../contracts/src/service/policy-schema.ts';
import type { Audit } from '../broker/audit.ts';
import type { NodeConfig } from '../config/node.ts';
import { paths } from '../config/paths.ts';
import type { ExecutionAdmission } from '../node/admission.ts';
import type { SshTargetManager } from '../node/ssh-target.ts';
import type { ServiceExecutor } from '../service/executor.ts';
import type { TraceService } from '../service/trace.ts';
import { subscribeWake } from '../wake.ts';
import { DirectConnection, type DirectConnectionTiming } from './connection.ts';
import { DirectOutboundDialer } from './dialer.ts';
import { DirectDiscovery, type OpenDiscoverySocket } from './discovery.ts';
import {
  type DirectIdentity,
  loadOrCreateDirectIdentity,
  matchPeerByCertSha256,
  sha256Der,
} from './identity.ts';
import { type LocalInterface, localLanInterfaces } from './network.ts';
import { type DirectFleetSyncBridge, DirectPeerLane } from './peer-lane.ts';
import { type DirectEndpointSource, DirectPeersCache } from './peers-cache.ts';
import { type BoundDirectServer, reconcileDirectListeners } from './tls-server.ts';

/**
 * How long a connection may take to answer after the network changed. Longer than the probe before a
 * call, because nobody waits for it and Wi-Fi is slow right after a machine joins.
 */
const NETWORK_CHANGE_PROBE_TIMEOUT_MS = 1_000;

/**
 * Light fallback check of `os.networkInterfaces()` ONLY when `direct.bind === 'lan'`.
 * Node/Bun `node:os` provides no OS netlink/SCDynamicStore event API, so offline network changes
 * (when no broker or peer socket drops) are detected via this low-frequency check (~0.05 ms/call,
 * zero network packets, zero disk I/O). Explicit bind arrays run zero periodic timers.
 */
const DEFAULT_LAN_INTERFACE_WATCH_MS = 10_000;

export interface DirectManagerDeps {
  readonly getConfig: () => NodeConfig;
  readonly serviceExecutor: ServiceExecutor;
  readonly streamAdmission: ExecutionAdmission;
  readonly streamConsumerSlots: BoundedAdmission;
  readonly sshTargets: SshTargetManager;
  readonly fleet: DirectFleetSyncBridge;
  readonly audit?: Audit;
  readonly traceService?: TraceService;
  readonly onAvailabilityChange: () => void;
  readonly onEndpointsChanged?: (endpoints: readonly DirectEndpoint[]) => void;
  readonly timing?: DirectConnectionTiming;
  /** Optional interface provider for deterministic network-change tests. */
  readonly getInterfaces?: (allowLoopback: boolean) => readonly LocalInterface[];
  /** Optional override for dynamic LAN interface watch interval (0 disables periodic check). */
  readonly lanInterfaceWatchMs?: number;
  /** Optional multicast socket for tests that need a network of their own. */
  readonly openDiscoverySocket?: OpenDiscoverySocket;
}

function interfacesFingerprint(interfaces: readonly LocalInterface[]): string {
  return interfaces.map((iface) => `${iface.address}/${iface.netmask}`).join(',');
}

/**
 * Owns the node's direct LAN mTLS listeners, event-driven outbound dialer (with a single
 * earliest-deadline backoff timer and zero 2 s sweep polling), durable hint cache, dynamic
 * interface reconciliation, and per-peer `DirectPeerLane` instances.
 */
export class DirectManager {
  private readonly identity: DirectIdentity;
  private readonly cache: DirectPeersCache;
  private readonly dialer: DirectOutboundDialer;
  private readonly discovery: DirectDiscovery | null;
  private readonly boundServers = new Map<string, BoundDirectServer>();
  private listening: DirectEndpoint[] = [];
  private readonly peerPins = new Map<NodeId, string>();
  private readonly lanes = new Map<NodeId, DirectPeerLane>();
  /** Tracks every inbound and outbound connection still completing `direct:hello` so revocations/stops close them too. */
  private readonly handshaking = new Map<
    DirectConnection,
    { readonly peerNodeId: NodeId; readonly certSha256: string }
  >();
  private readonly lastError = new Map<NodeId, string>();
  private readonly lastEndpoint = new Map<
    NodeId,
    { endpoint: DirectEndpoint; source: DirectEndpointSource | 'inbound' }
  >();
  private totalInboundSockets = 0;
  private readonly authenticatedInbound = new Set<DirectConnection>();
  private lastInterfaceFp: string;
  private lanWatchTimer: ReturnType<typeof setInterval> | undefined;
  private stopWake: (() => void) | undefined;
  private refreshInFlight: Promise<void> | null = null;
  private refreshPending = false;
  private stopped = false;

  constructor(private readonly deps: DirectManagerDeps) {
    const config = deps.getConfig();
    this.identity = loadOrCreateDirectIdentity(
      config.direct.certPath ?? paths.directCert,
      config.direct.keyPath ?? paths.directKey,
    );
    this.cache = new DirectPeersCache(
      config.direct.peersCachePath ?? paths.directPeersCache,
    );
    this.lastInterfaceFp = interfacesFingerprint(
      this.readInterfaces(config.direct.allowLoopback),
    );
    this.syncPeerPins(config.direct.peers);
    this.dialer = new DirectOutboundDialer({
      getConfig: this.deps.getConfig,
      identity: this.identity,
      cache: this.cache,
      peerPins: this.peerPins,
      getLane: (peerId) => this.lanes.get(peerId),
      ensureLane: (peerId) => this.ensureLane(peerId),
      readInterfaces: (allowLoopback) => this.readInterfaces(allowLoopback),
      isOwnListeningEndpoint: (ep) => this.isOwnListeningEndpoint(ep),
      isStopped: () => this.stopped,
      fleet: this.deps.fleet,
      audit: this.deps.audit,
      timing: this.deps.timing,
      onHandshakeStart: (conn, peerNodeId, certSha256) => {
        this.handshaking.set(conn, { peerNodeId, certSha256 });
      },
      onHandshakeEnd: (conn) => {
        this.handshaking.delete(conn);
      },
      onPeerReady: (peerId, endpoint, source) => {
        this.lastError.delete(peerId);
        this.lastEndpoint.set(peerId, { endpoint, source });
      },
      onPeerError: (peerId, reason) => {
        this.lastError.set(peerId, reason);
        // The hinted places did not answer: the peer may have another address on this network now.
        this.discovery?.query();
      },
    });
    this.discovery =
      config.direct.discovery === 'mdns'
        ? new DirectDiscovery({
            certSha256: this.identity.certSha256,
            allowLoopback: config.direct.allowLoopback,
            readInterfaces: () => this.readInterfaces(config.direct.allowLoopback),
            onPeer: (certSha256, endpoint) => this.ingestDiscovered(certSha256, endpoint),
            openSocket: this.deps.openDiscoverySocket,
          })
        : null;
  }

  get certSha256(): string {
    return this.identity.certSha256;
  }

  get listeningEndpoints(): readonly DirectEndpoint[] {
    return this.listening;
  }

  /** Starts TLS listeners on private LAN interfaces and dials cached peers by event (no sweep loop). */
  async start(): Promise<void> {
    if (this.stopped) return;
    const config = this.deps.getConfig();
    if (!config.direct.enabled) return;

    await this.reconcileListeners(true);
    this.dialer.triggerAll();
    this.stopWake ??= subscribeWake(() => {
      // Announcements sent while this machine slept are gone, so it asks once itself.
      void this.refreshNetwork().then(() => this.discovery?.query());
    });

    const watchMs = this.deps.lanInterfaceWatchMs ?? DEFAULT_LAN_INTERFACE_WATCH_MS;
    if (config.direct.bind === 'lan' && watchMs > 0) {
      this.lanWatchTimer = setInterval(() => {
        void this.refreshNetwork();
      }, watchMs);
      this.lanWatchTimer.unref();
    }
  }

  /**
   * Re-reads local private interfaces, binds newly appeared hosts, closes departed hosts, notifies
   * brokers when listening endpoints changed, resets dial backoffs on interface changes, and dials.
   */
  async refreshNetwork(): Promise<void> {
    if (this.stopped) return;
    if (this.refreshInFlight !== null) {
      this.refreshPending = true;
      await this.refreshInFlight;
      return;
    }
    const run = (async () => {
      do {
        this.refreshPending = false;
        if (this.stopped) return;
        const config = this.deps.getConfig();
        if (!config.direct.enabled) return;
        const fp = interfacesFingerprint(
          this.readInterfaces(config.direct.allowLoopback),
        );
        const networkChanged = fp !== this.lastInterfaceFp;
        if (networkChanged) this.cache.forgetDiscovered();
        const listenersChanged = await this.reconcileListeners(false);
        if (networkChanged || listenersChanged) {
          this.lastInterfaceFp = fp;
          this.cache.resetAllBackoffs();
          // A connection over an address that is gone gets neither FIN nor RST: ask it now, or the
          // first call after the change would be the one to find out.
          for (const peerId of this.lanes.keys()) this.verifyConnection(peerId);
          this.dialer.triggerAll();
        }
      } while (this.refreshPending && !this.stopped);
    })();
    this.refreshInFlight = run;
    try {
      await run;
    } finally {
      this.refreshInFlight = null;
    }
  }

  /** Returns the ready direct lane serving `target`, or `undefined` when unavailable. */
  readyLaneFor(target: NodeId): DirectPeerLane | undefined {
    const lane = this.lanes.get(target);
    return lane?.serves ? lane : undefined;
  }

  /** Ingests untrusted LAN routing hints from a broker and triggers immediate dialing. */
  ingestPeerHints(peers: Readonly<Record<NodeId, readonly DirectEndpoint[]>>): void {
    if (this.stopped) return;
    const localNodeId = this.deps.getConfig().nodeId;
    for (const [peerId, endpoints] of Object.entries(peers)) {
      if (peerId === localNodeId) continue;
      if (!this.peerPins.has(peerId)) continue;
      this.cache.update(peerId, endpoints);
      this.dialer.maybeDialPeer(peerId);
    }
    this.dialer.scheduleNextRetryTimer();
  }

  /** Takes an answer from the local network: only a certificate of the signed fleet is worth a dial. */
  private ingestDiscovered(certSha256: string, endpoint: DirectEndpoint): void {
    if (this.stopped) return;
    const peerId = matchPeerByCertSha256(this.peerPins, certSha256);
    if (peerId === null) return;
    // A connected peer that answers from a new place may have left the old one without a word.
    if (this.cache.discover(peerId, endpoint)) this.verifyConnection(peerId);
    this.dialer.maybeDialPeer(peerId);
    this.dialer.scheduleNextRetryTimer();
  }

  /** Closes the idle connection of a peer when it no longer answers; the dialer then finds a new one. */
  private verifyConnection(peerId: NodeId): void {
    void this.lanes.get(peerId)?.ensureAlive(NETWORK_CHANGE_PROBE_TIMEOUT_MS);
  }

  /** Pushes a newly adopted signed fleet bundle to every currently ready direct peer. */
  pushFleetUpdateToAll(): void {
    for (const lane of this.lanes.values()) lane.pushFleetUpdate();
  }

  /** Applies live fleet/config updates: swaps pinned certs, revokes active & handshaking peers, dials new ones. */
  updatePolicy(nextConfig: NodeConfig, nextServicePolicy: ServicePolicy): void {
    const prevPins = new Map(this.peerPins);
    this.syncPeerPins(nextConfig.direct.peers);
    this.cache.pruneTo(new Set(this.peerPins.keys()));

    // Close any in-flight handshaking connections whose peer pin was removed or rotated.
    for (const [conn, meta] of [...this.handshaking.entries()]) {
      const nextPin = this.peerPins.get(meta.peerNodeId);
      if (nextPin === undefined || nextPin !== meta.certSha256) {
        conn.close('peer-cert-revoked-during-handshake');
      }
    }

    for (const [peerId, lane] of [...this.lanes.entries()]) {
      const nextPin = this.peerPins.get(peerId);
      const prevPin = prevPins.get(peerId);
      if (nextPin === undefined || (prevPin !== undefined && prevPin !== nextPin)) {
        lane.disconnect('peer-cert-revoked-or-rotated');
        this.lanes.delete(peerId);
        continue;
      }
      lane.revokeDisallowed(nextServicePolicy, nextConfig.direct.sshCallers);
      lane.pushFleetUpdate();
    }
    this.dialer.triggerAll();
  }

  status(): DirectStatus {
    const peers: DirectPeerStatus[] = [];
    for (const peerId of [...this.peerPins.keys()].sort()) {
      const lane = this.lanes.get(peerId);
      const next = this.cache.candidates(peerId)[0];
      const last = this.lastEndpoint.get(peerId);
      const backoffMs = this.cache.backoffRemainingMs(peerId);
      const state: DirectPeerStatus['state'] = lane?.ready
        ? 'ready'
        : this.dialer.isDialing(peerId)
          ? 'connecting'
          : backoffMs > 0
            ? 'backoff'
            : 'idle';
      peers.push({
        nodeId: peerId,
        state,
        endpoint: last?.endpoint ?? next?.endpoint ?? null,
        source: last?.source ?? next?.source ?? null,
        rttMs: lane?.lastRttMs ?? null,
        fleetSerial: lane?.peerFleetSerial ?? null,
        lastError: this.lastError.get(peerId) ?? null,
      });
    }
    return {
      enabled: true,
      listening: this.listening
        .slice(0, MAX_DIRECT_ENDPOINTS)
        .map((ep) => ({ host: ep.host, port: ep.port })),
      certSha256: this.identity.certSha256,
      peers,
    };
  }

  async stopProducers(): Promise<void> {
    await Promise.all([...this.lanes.values()].map((lane) => lane.stopProducers()));
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    this.dialer.stop();
    if (this.lanWatchTimer !== undefined) {
      clearInterval(this.lanWatchTimer);
      this.lanWatchTimer = undefined;
    }
    this.stopWake?.();
    this.stopWake = undefined;
    await this.discovery?.stop();
    for (const conn of [...this.handshaking.keys()]) {
      conn.close('agent-stopping');
    }
    this.handshaking.clear();
    for (const lane of this.lanes.values()) lane.disconnect('agent-stopping');
    this.lanes.clear();
    const servers = [...this.boundServers.values()];
    this.boundServers.clear();
    this.listening = [];
    await Promise.all(
      servers.map(
        ({ server }) =>
          new Promise<void>((resolve) => {
            server.close(() => resolve());
          }),
      ),
    );
  }

  private readInterfaces(allowLoopback: boolean): readonly LocalInterface[] {
    return this.deps.getInterfaces
      ? this.deps.getInterfaces(allowLoopback)
      : localLanInterfaces(allowLoopback);
  }

  private async reconcileListeners(initial: boolean): Promise<boolean> {
    const config = this.deps.getConfig();
    const { changed, listening } = await reconcileDirectListeners({
      config,
      interfaces: this.readInterfaces(config.direct.allowLoopback),
      boundServers: this.boundServers,
      identity: this.identity,
      initial,
      isStopped: () => this.stopped,
      handshakeTimeoutMs: this.deps.timing?.handshakeTimeoutMs,
      audit: this.deps.audit,
      countUnauthenticated: () =>
        Math.max(0, this.totalInboundSockets - this.authenticatedInbound.size),
      onRawSocketOpened: () => {
        this.totalInboundSockets += 1;
        let released = false;
        return () => {
          if (released) return;
          released = true;
          this.totalInboundSockets = Math.max(0, this.totalInboundSockets - 1);
        };
      },
      onSecureSocket: (socket) => this.handleInboundSocket(socket),
    });
    if (changed || initial) {
      this.listening = listening;
      this.deps.onEndpointsChanged?.(this.listening);
      void this.discovery?.listenOn(this.listening);
    }
    return changed;
  }

  private isOwnListeningEndpoint(ep: DirectEndpoint): boolean {
    return this.listening.some((own) => own.host === ep.host && own.port === ep.port);
  }

  private syncPeerPins(
    peers: Readonly<Record<NodeId, { readonly certSha256: string }>>,
  ): void {
    const localNodeId = this.deps.getConfig().nodeId;
    this.peerPins.clear();
    for (const [peerId, entry] of Object.entries(peers)) {
      if (peerId !== localNodeId) this.peerPins.set(peerId, entry.certSha256);
    }
  }

  private ensureLane(peerId: NodeId): DirectPeerLane {
    let lane = this.lanes.get(peerId);
    if (lane === undefined) {
      lane = new DirectPeerLane({
        peerNodeId: peerId,
        getConfig: this.deps.getConfig,
        serviceExecutor: this.deps.serviceExecutor,
        streamAdmission: this.deps.streamAdmission,
        streamConsumerSlots: this.deps.streamConsumerSlots,
        sshTargets: this.deps.sshTargets,
        fleet: this.deps.fleet,
        audit: this.deps.audit,
        traceService: this.deps.traceService,
        onAvailabilityChange: this.deps.onAvailabilityChange,
        onConnectionLost: (lostPeerId, reason) => {
          this.lastError.set(lostPeerId, reason);
          if (!this.stopped && this.peerPins.has(lostPeerId)) {
            // Re-dial after a brief backoff on connection loss so a restarted peer reconnects automatically.
            this.cache.recordFailure(lostPeerId);
            this.dialer.scheduleNextRetryTimer();
          }
        },
      });
      this.lanes.set(peerId, lane);
    }
    return lane;
  }

  private handleInboundSocket(socket: TLSSocket): void {
    const config = this.deps.getConfig();
    const remoteAddress = socket.remoteAddress ?? 'unknown';
    if (this.stopped || !config.direct.enabled) {
      socket.destroy();
      return;
    }
    const peer = socket.getPeerCertificate(true);
    const actualSha256 = sha256Der(peer?.raw);
    if (actualSha256 === null) {
      this.deps.audit?.write({
        kind: 'direct-connect-refused',
        node: config.nodeId,
        remoteAddress,
        reason: 'unknown-cert',
        certPrefix: null,
        detail: 'peer presented no client certificate',
      });
      socket.destroy();
      return;
    }
    const peerNodeId = matchPeerByCertSha256(this.peerPins, actualSha256);
    if (peerNodeId === null) {
      this.deps.audit?.write({
        kind: 'direct-connect-refused',
        node: config.nodeId,
        remoteAddress,
        reason: 'unknown-cert',
        certPrefix: actualSha256.slice(0, 12),
        detail: 'peer certificate fingerprint is not in signed fleet direct.peers',
      });
      socket.destroy();
      return;
    }

    const lane = this.ensureLane(peerNodeId);
    const conn = new DirectConnection(
      crypto.randomUUID(),
      peerNodeId,
      'inbound',
      actualSha256,
      socket,
      {
        localNodeId: config.nodeId,
        localServes: () => this.deps.getConfig().serves,
        localFleetSerial: () => this.deps.fleet.currentSerial(),
        hasActiveWork: () => lane.hasActiveWorkFor(conn),
        onReady: (readyConn) => {
          this.handshaking.delete(readyConn);
          if (
            this.stopped ||
            !this.deps.getConfig().direct.enabled ||
            this.peerPins.get(peerNodeId) !== readyConn.verifiedCertSha256
          ) {
            this.deps.audit?.write({
              kind: 'direct-connect-refused',
              node: this.deps.getConfig().nodeId,
              remoteAddress: readyConn.remoteAddress,
              reason: 'unknown-cert',
              certPrefix: readyConn.verifiedCertSha256.slice(0, 12),
              detail: 'peer pin revoked or rotated during direct:hello handshake',
            });
            readyConn.close('peer-cert-revoked-during-handshake');
            return;
          }
          this.authenticatedInbound.add(readyConn);
          socket.setTimeout(0);
          this.lastError.delete(peerNodeId);
          this.lastEndpoint.set(peerNodeId, {
            endpoint: { host: readyConn.remoteAddress, port: socket.remotePort ?? 0 },
            source: 'inbound',
          });
          void lane.attachConnection(readyConn);
        },
        onFrame: (activeConn, frame) => lane.handleFrame(activeConn, frame),
        onClose: (closedConn, reason) => {
          this.handshaking.delete(closedConn);
          this.authenticatedInbound.delete(closedConn);
          lane.handleConnectionClosed(closedConn, reason);
        },
        timing: this.deps.timing,
      },
      MAX_FRAME_BYTES,
    );
    this.handshaking.set(conn, { peerNodeId, certSha256: actualSha256 });
  }
}
