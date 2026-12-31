import { constants } from 'node:crypto';
import tls, { type TLSSocket } from 'node:tls';
import {
  type DirectHello,
  DirectHelloSchema,
  DirectPingSchema,
  DirectPongSchema,
} from '../../../contracts/src/protocol/direct.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import {
  type DirectFrame,
  DirectFramedSocket,
  type DirectFramePriority,
} from './framing.ts';
import { sha256Der } from './identity.ts';

/** Maximum time allowed for TLS + bidirectional `direct:hello` before destroying the socket. */
export const DIRECT_HANDSHAKE_TIMEOUT_MS = 5_000;
/** Silence duration after which a pre-dispatch `direct:ping` verifies liveness before sending work. */
const DIRECT_IDLE_PROBE_AFTER_MS = 2_000;
/** Maximum wait for a pre-dispatch `direct:ping` reply before falling back to broker or replacing a dead socket. */
const DIRECT_PRE_DISPATCH_PROBE_TIMEOUT_MS = 250;
/** Probe interval while in-flight calls/streams/SSH are open; completely idle connections send zero probes. */
const DIRECT_ACTIVE_HEARTBEAT_INTERVAL_MS = 2_000;
/** Maximum silence while in-flight work is open before tearing down a silently dropped TCP connection. */
const DIRECT_ACTIVE_SILENCE_TIMEOUT_MS = 5_000;

/**
 * How long a peer that was asked to give an idle connection up may take to close it. It closes as soon
 * as it reads the words; this is for one that died. Waiting costs a socket, hurrying costs a call.
 */
const DIRECT_RETIRE_TIMEOUT_MS = 5_000;

export interface DirectConnectionTiming {
  readonly handshakeTimeoutMs?: number;
  readonly idleProbeAfterMs?: number;
  readonly preDispatchProbeTimeoutMs?: number;
  readonly activeHeartbeatIntervalMs?: number;
  readonly activeSilenceTimeoutMs?: number;
}

export interface DirectConnectionHooks {
  readonly localNodeId: NodeId;
  readonly localServes: () => boolean;
  readonly localFleetSerial: () => number | null;
  readonly hasActiveWork: () => boolean;
  readonly onReady: (conn: DirectConnection, hello: DirectHello) => void;
  readonly onFrame: (conn: DirectConnection, frame: DirectFrame) => void;
  readonly onClose: (conn: DirectConnection, reason: string) => void;
  readonly onRtt?: (rttMs: number) => void;
  readonly timing?: DirectConnectionTiming;
}

interface PendingPing {
  readonly sentAtMs: number;
  readonly timer: ReturnType<typeof setTimeout>;
  resolve(alive: boolean): void;
}

/**
 * One authenticated `node:tls` direct connection between two inner nodes.
 *
 * Lifecycle:
 * 1. mTLS handshake completes and caller/server verify the exact peer DER SHA-256 pin before
 *    handing the socket to `DirectConnection`.
 * 2. Both sides immediately send `direct:hello`; the connection becomes `ready` ONLY after the
 *    peer's validated `direct:hello` arrives (prevents TLS 1.3 false-ready before server cert check).
 * 3. While idle, zero heartbeat packets are sent. Before dispatching after `> idleProbeAfterMs` of
 *    silence, `probeBeforeDispatch()` verifies liveness within `preDispatchProbeTimeoutMs`: when
 *    in-flight work exists on this connection, a slow probe only redirects the new call to the
 *    broker while this connection's own active watchdog (`activeSilenceTimeoutMs`) judges liveness.
 */
export class DirectConnection {
  readonly framed: DirectFramedSocket;
  readonly remoteAddress: string;
  readonly tlsVersion: string;
  private _ready = false;
  private _everReady = false;
  private _closed = false;
  private _draining = false;
  /** We asked the peer to give this connection up and wait for it to close its side. */
  private awaitingPeerClose = false;
  private closing = false;
  private retireTimer: ReturnType<typeof setTimeout> | undefined;
  private _peerHello: DirectHello | null = null;
  private _lastInboundAtMs = performance.now();
  private _lastOutboundAtMs = performance.now();
  private _lastRttMs: number | null = null;
  private handshakeTimer: ReturnType<typeof setTimeout> | undefined;
  private activeTimer: ReturnType<typeof setInterval> | undefined;
  private readonly pendingPings = new Map<string, PendingPing>();
  private inFlightPreProbe: Promise<boolean> | null = null;

  private readonly idleProbeAfterMs: number;
  private readonly preDispatchProbeTimeoutMs: number;
  private readonly activeHeartbeatIntervalMs: number;
  private readonly activeSilenceTimeoutMs: number;

  constructor(
    readonly id: string,
    readonly peerNodeId: NodeId,
    readonly direction: 'inbound' | 'outbound',
    readonly verifiedCertSha256: string,
    private readonly socket: TLSSocket,
    private readonly hooks: DirectConnectionHooks,
    maxFrameBytes?: number,
  ) {
    this.remoteAddress = socket.remoteAddress ?? 'unknown';
    this.tlsVersion = socket.getProtocol() ?? 'unknown';
    this.idleProbeAfterMs = hooks.timing?.idleProbeAfterMs ?? DIRECT_IDLE_PROBE_AFTER_MS;
    this.preDispatchProbeTimeoutMs =
      hooks.timing?.preDispatchProbeTimeoutMs ?? DIRECT_PRE_DISPATCH_PROBE_TIMEOUT_MS;
    this.activeHeartbeatIntervalMs =
      hooks.timing?.activeHeartbeatIntervalMs ?? DIRECT_ACTIVE_HEARTBEAT_INTERVAL_MS;
    this.activeSilenceTimeoutMs =
      hooks.timing?.activeSilenceTimeoutMs ?? DIRECT_ACTIVE_SILENCE_TIMEOUT_MS;

    socket.setNoDelay(true);
    this.framed = new DirectFramedSocket(
      socket,
      {
        onFrame: (frame) => this.handleFrame(frame),
        onProtocolError: (detail) => this.close(`protocol-error: ${detail}`),
        // Count raw inbound byte flow as liveness so a single large frame taking > 5 s over a slow
        // link (e.g. 1 MiB at 60-100 KB/s) never triggers false silence teardown.
        onInboundBytes: () => {
          this._lastInboundAtMs = performance.now();
        },
        onPendingWritesChange: () => {
          this.notifyActiveWorkChanged();
        },
      },
      maxFrameBytes,
    );

    const handshakeTimeoutMs =
      hooks.timing?.handshakeTimeoutMs ?? DIRECT_HANDSHAKE_TIMEOUT_MS;
    this.handshakeTimer = setTimeout(() => {
      if (!this._ready && !this._closed) {
        this.close('direct:hello handshake timed out');
      }
    }, handshakeTimeoutMs);
    this.handshakeTimer.unref();

    socket.on('error', (error) => {
      this.close(`socket-error: ${error.message}`);
    });
    socket.on('close', () => {
      this.finishClose('socket-closed');
    });

    // Send our `direct:hello` right away after mTLS pin verification succeeded.
    const hello: DirectHello = {
      protocolVersion: 2,
      nodeId: hooks.localNodeId,
      fleetSerial: hooks.localFleetSerial(),
      serves: hooks.localServes(),
    };
    if (!this.framed.send('direct:hello', hello, 'high')) {
      this.close('failed to send direct:hello');
    }
  }

  get ready(): boolean {
    return this._ready && !this._closed && !this._draining;
  }

  get everReady(): boolean {
    return this._everReady;
  }

  get closed(): boolean {
    return this._closed;
  }

  get draining(): boolean {
    return this._draining;
  }

  get peerHello(): DirectHello | null {
    return this._peerHello;
  }

  get lastRttMs(): number | null {
    return this._lastRttMs;
  }

  /**
   * Gives this connection up in favour of another one. We dispatch nothing more on it, but the peer
   * may have sent a call before it reads this: only its own close says that no such call is under way.
   */
  retire(): void {
    if (this._closed || this._draining) return;
    this.send('direct:superseded', {}, 'high');
    this._draining = true;
    this.awaitingPeerClose = true;
    this.settleDraining();
  }

  /** The peer gave this connection up: every call it made on it arrived before these words. */
  private acceptRetirement(): void {
    this._draining = true;
    this.awaitingPeerClose = false;
    this.settleDraining();
  }

  /** Closes a given up connection as soon as nothing can be lost on it. */
  private settleDraining(): void {
    clearTimeout(this.retireTimer);
    this.retireTimer = undefined;
    if (this._closed) return;
    if (this.hooks.hasActiveWork()) {
      this.startActiveWatchdog();
      return;
    }
    this.stopActiveWatchdog();
    if (!this.awaitingPeerClose) {
      this.gracefulClose('superseded-drained');
      return;
    }
    this.retireTimer = setTimeout(() => {
      this.gracefulClose('superseded');
    }, DIRECT_RETIRE_TIMEOUT_MS);
    this.retireTimer.unref();
  }

  /** Call whenever THIS connection's in-flight call/stream/SSH count changes to arm or disarm its watchdog. */
  notifyActiveWorkChanged(): void {
    if (this._closed) return;
    if (this._draining) {
      this.settleDraining();
      return;
    }
    if (this._ready && this.hooks.hasActiveWork()) {
      this.startActiveWatchdog();
    } else {
      this.stopActiveWatchdog();
    }
  }

  send(event: string, payload: unknown, priority?: DirectFramePriority): boolean {
    if (this._closed || !this._ready) return false;
    this._lastOutboundAtMs = performance.now();
    return this.framed.send(event, payload, priority);
  }

  sendBulk(event: string, payload: unknown): Promise<boolean> {
    if (this._closed || !this._ready) return Promise.resolve(false);
    this._lastOutboundAtMs = performance.now();
    return this.framed.sendBulk(event, payload);
  }

  /**
   * Ensures the direct link is still alive before dispatching new work when it has been idle
   * longer than `idleProbeAfterMs`. Coalesces concurrent callers onto one short `direct:ping`.
   * If this connection has NO active work and the probe times out, destroys the dead socket; if
   * active work IS running on this connection, leaves teardown to the active silence watchdog so
   * a momentary slow RTT never kills a healthy live stream.
   */
  probeBeforeDispatch(timeoutMs = this.preDispatchProbeTimeoutMs): Promise<boolean> {
    if (!this.ready) return Promise.resolve(false);
    const silentMs = performance.now() - this._lastInboundAtMs;
    if (silentMs <= this.idleProbeAfterMs) return Promise.resolve(true);
    if (this.inFlightPreProbe !== null) return this.inFlightPreProbe;
    const probe = this.sendPing(timeoutMs).then((alive) => {
      this.inFlightPreProbe = null;
      if (!alive && !this._closed && !this.hooks.hasActiveWork()) {
        this.close('silent-disconnect-pre-dispatch-probe');
      }
      return alive && this.ready;
    });
    this.inFlightPreProbe = probe;
    return probe;
  }

  /** Immediate short liveness probe used before rejecting a returning peer's new connection. */
  probeLiveness(timeoutMs = this.preDispatchProbeTimeoutMs): Promise<boolean> {
    if (this._closed || !this._ready) return Promise.resolve(false);
    if (performance.now() - this._lastInboundAtMs <= timeoutMs) {
      return Promise.resolve(true);
    }
    return this.sendPing(timeoutMs);
  }

  /** Gracefully half-closes (`FIN`) so already-sent frames finish arriving before `destroy()`. */
  gracefulClose(reason: string, graceMs = 500): void {
    if (this._closed || this.closing) return;
    this.closing = true;
    this._draining = true;
    if (!this.socket.destroyed) this.socket.end();
    const timer = setTimeout(() => {
      if (!this._closed) this.close(reason);
    }, graceMs);
    timer.unref();
  }

  close(reason: string): void {
    if (this._closed) return;
    this.finishClose(reason);
    if (!this.socket.destroyed) this.socket.destroy();
  }

  private sendPing(timeoutMs: number): Promise<boolean> {
    if (this._closed || !this._ready) return Promise.resolve(false);
    const id = crypto.randomUUID().slice(0, 16);
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        if (this.pendingPings.delete(id)) resolve(false);
      }, timeoutMs);
      timer.unref();
      this.pendingPings.set(id, {
        sentAtMs: performance.now(),
        timer,
        resolve,
      });
      if (!this.framed.send('direct:ping', { id }, 'high')) {
        clearTimeout(timer);
        this.pendingPings.delete(id);
        resolve(false);
      } else {
        this._lastOutboundAtMs = performance.now();
      }
    });
  }

  private startActiveWatchdog(): void {
    if (this.activeTimer !== undefined || this._closed) return;
    this.activeTimer = setInterval(
      () => {
        if (this._closed) {
          this.stopActiveWatchdog();
          return;
        }
        if (!this.hooks.hasActiveWork()) {
          this.stopActiveWatchdog();
          if (this._draining) this.settleDraining();
          return;
        }
        const now = performance.now();
        const silentMs = now - this._lastInboundAtMs;
        if (silentMs >= this.activeSilenceTimeoutMs) {
          this.close(`silent-disconnect-active-${Math.round(silentMs)}ms`);
          return;
        }
        if (silentMs >= this.activeHeartbeatIntervalMs) {
          void this.sendPing(
            Math.max(250, this.activeSilenceTimeoutMs - Math.floor(silentMs)),
          );
        } else if (now - this._lastOutboundAtMs >= this.activeHeartbeatIntervalMs) {
          // Inbound bytes are actively flowing (e.g. peer streaming a 1 MiB response over a slow
          // link), so send a tiny ping on our free return channel to refresh the peer's watchdog too.
          void this.sendPing(this.activeSilenceTimeoutMs);
        }
      },
      Math.min(1_000, Math.max(100, Math.floor(this.activeHeartbeatIntervalMs / 2))),
    );
    this.activeTimer.unref();
  }

  private stopActiveWatchdog(): void {
    if (this.activeTimer === undefined) return;
    clearInterval(this.activeTimer);
    this.activeTimer = undefined;
  }

  private handleFrame(frame: DirectFrame): void {
    if (this._closed) return;
    this._lastInboundAtMs = performance.now();

    if (!this._ready) {
      if (frame.event !== 'direct:hello') {
        this.close(`unexpected frame '${frame.event}' before direct:hello`);
        return;
      }
      const parsed = DirectHelloSchema.safeParse(frame.payload);
      if (!parsed.success) {
        this.close('invalid direct:hello payload');
        return;
      }
      if (parsed.data.nodeId !== this.peerNodeId) {
        this.close(
          `direct:hello nodeId '${parsed.data.nodeId}' mismatches mTLS peer '${this.peerNodeId}'`,
        );
        return;
      }
      if (this.handshakeTimer !== undefined) {
        clearTimeout(this.handshakeTimer);
        this.handshakeTimer = undefined;
      }
      this._peerHello = parsed.data;
      this._ready = true;
      this._everReady = true;
      this.framed.markAuthenticated();
      this.hooks.onReady(this, parsed.data);
      this.notifyActiveWorkChanged();
      return;
    }

    if (frame.event === 'direct:ping') {
      const parsed = DirectPingSchema.safeParse(frame.payload);
      if (parsed.success) {
        this.framed.send('direct:pong', { id: parsed.data.id }, 'high');
      }
      return;
    }

    if (frame.event === 'direct:pong') {
      const parsed = DirectPongSchema.safeParse(frame.payload);
      if (!parsed.success) return;
      const pending = this.pendingPings.get(parsed.data.id);
      if (pending === undefined) return;
      this.pendingPings.delete(parsed.data.id);
      clearTimeout(pending.timer);
      const rttMs = Math.max(0, performance.now() - pending.sentAtMs);
      this._lastRttMs = rttMs;
      this.hooks.onRtt?.(rttMs);
      pending.resolve(true);
      return;
    }

    if (frame.event === 'direct:superseded') {
      this.acceptRetirement();
      return;
    }

    this.hooks.onFrame(this, frame);
  }

  private finishClose(reason: string): void {
    if (this._closed) return;
    this._closed = true;
    this._ready = false;
    if (this.handshakeTimer !== undefined) {
      clearTimeout(this.handshakeTimer);
      this.handshakeTimer = undefined;
    }
    this.stopActiveWatchdog();
    clearTimeout(this.retireTimer);
    for (const pending of this.pendingPings.values()) {
      clearTimeout(pending.timer);
      pending.resolve(false);
    }
    this.pendingPings.clear();
    this.framed.dispose();
    this.hooks.onClose(this, reason);
  }
}

/**
 * Dials a pinned peer over `node:tls` (TLS 1.3, session tickets disabled so every connect runs
 * full `CertificateVerify`), verifying the server's exact DER SHA-256 fingerprint before returning
 * the socket. Never transmits application bytes to an unpinned server.
 */
export function dialDirectTls(options: {
  host: string;
  port: number;
  cert: string;
  key: string;
  expectedServerSha256: string;
  timeoutMs?: number;
}): Promise<
  | { ok: true; socket: TLSSocket; certSha256: string }
  | { ok: false; reason: string; certPrefix: string | null }
> {
  const timeoutMs = options.timeoutMs ?? DIRECT_HANDSHAKE_TIMEOUT_MS;
  return new Promise((resolve) => {
    let settled = false;
    const finish = (
      outcome:
        | { ok: true; socket: TLSSocket; certSha256: string }
        | { ok: false; reason: string; certPrefix: string | null },
    ): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(outcome);
    };

    const socket = tls.connect({
      host: options.host,
      port: options.port,
      cert: options.cert,
      key: options.key,
      rejectUnauthorized: false,
      // Disable TLS session tickets so every reconnect performs full mutual CertificateVerify.
      secureOptions: constants.SSL_OP_NO_TICKET,
    });

    const timer = setTimeout(() => {
      socket.destroy();
      finish({ ok: false, reason: 'dial-timeout', certPrefix: null });
    }, timeoutMs);
    timer.unref();

    socket.once('secureConnect', () => {
      const peer = socket.getPeerCertificate(true);
      const actualSha256 = sha256Der(peer?.raw);
      if (actualSha256 === null || actualSha256 !== options.expectedServerSha256) {
        socket.destroy();
        finish({
          ok: false,
          reason: 'server-cert-mismatch',
          certPrefix: actualSha256?.slice(0, 12) ?? null,
        });
        return;
      }
      finish({ ok: true, socket, certSha256: actualSha256 });
    });

    socket.once('error', (error) => {
      finish({ ok: false, reason: error.message, certPrefix: null });
    });

    socket.once('close', () => {
      finish({ ok: false, reason: 'closed-during-handshake', certPrefix: null });
    });
  });
}
