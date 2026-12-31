import { createConnection, type Socket } from 'node:net';
import {
  type BoundedOperationLease,
  createBoundedAdmission,
  createRemoteCreditWindow,
  type RemoteCreditWindow,
} from 'stitchkit/application';
import {
  capacityRefusal,
  NOT_REFUSED,
  policyRefusal,
  type Refused,
  requestRefusal,
  transportFailure,
  unclassifiedFailure,
} from '../../../contracts/src/protocol/failure.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import {
  SSH_DEFAULT_WINDOW_BYTES,
  type SshAccept,
  type SshClose,
  type SshCloseReason,
  type SshData,
  type SshHalfClose,
  type SshLimits,
  type SshTargetAck,
  type SshWindow,
} from '../../../contracts/src/protocol/ssh.ts';
import type { NodeConfig } from '../config/node.ts';
import { wireLogger } from '../logger.ts';

/** Bound on loopback TCP connect + SSH-2.0 banner arrival from the target machine's own `sshd`. */
const SSH_LOOPBACK_CONNECT_TIMEOUT_MS = 10_000;
/** RFC 4253 bounds the SSH identification line to 255 bytes; reject oversized non-SSH greetings. */
const MAX_SSH_BANNER_LINE_BYTES = 256;
/** Require an RFC 4253 server identification string (`SSH-2.0-...` or `SSH-1.99-...`) before forwarding bytes. */
const SSH_BANNER_PREFIX = /^SSH-[12]\./;

export interface SshCloseStats {
  readonly callerToTargetBytes: number;
  readonly targetToCallerBytes: number;
}

export interface SshLaneTransport {
  data(frame: SshData): void;
  window(frame: SshWindow): void;
  halfClose(frame: SshHalfClose): void;
  close(frame: SshClose, stats?: SshCloseStats): void;
}

interface PendingTargetAccept {
  readonly sessionId: string;
  readonly laneId: string;
  readonly from: NodeId;
  cancel(refused: Refused): void;
}

interface TargetSession {
  readonly sessionId: string;
  readonly laneId: string;
  readonly from: NodeId;
  readonly callerProcess: SshAccept['open']['callerProcess'] | null;
  readonly limits: SshLimits;
  readonly transport: SshLaneTransport;
  readonly socket: Socket;
  readonly lease: BoundedOperationLease;
  readonly startedAtMs: number;
  readonly outboundCredit: RemoteCreditWindow;
  readonly outboundQueue: Array<Uint8Array<ArrayBuffer>>;
  outboundSeq: number;
  expectedInboundSeq: number;
  callerToTargetBytes: number;
  targetToCallerBytes: number;
  pendingInboundReplenishBytes: number;
  inboundWindowThresholdBytes: number;
  socketBackpressured: boolean;
  callerHalfClosed: boolean;
  targetHalfClosed: boolean;
  targetHalfCloseSent: boolean;
  lifetimeTimer: ReturnType<typeof setTimeout> | null;
  idleTimer: ReturnType<typeof setTimeout> | null;
}

function clearTimer(timer: ReturnType<typeof setTimeout> | null): void {
  if (timer !== null) clearTimeout(timer);
}

function copyBytes(view: Uint8Array): Uint8Array<ArrayBuffer> {
  const owned = new Uint8Array(view.byteLength);
  owned.set(view);
  return owned;
}

/**
 * Target-node handler for incoming `ssh:accept` sessions (ADR 0015).
 *
 * Enforces local opt-in (`ssh.enabled`, `ssh.allowCallers`, `ssh.maxSessions`), dials strictly
 * `127.0.0.1:<ssh.port>` with `TCP_NODELAY`, verifies an RFC 4253 `SSH-` server banner before
 * acknowledging or forwarding a single caller byte, tracks in-flight dials so lane disconnect or
 * `stop()` leaves zero leaked sessions, splits outbound chunks to fit small credit windows, and
 * logs metadata-only open/close records without ever logging stream contents.
 */
export class SshTargetManager {
  private readonly sessions = new Map<string, TargetSession>();
  private readonly pending = new Map<string, PendingTargetAccept>();
  private readonly admission;
  private ssh: NodeConfig['ssh'];

  constructor(private readonly config: NodeConfig) {
    this.ssh = config.ssh;
    this.admission = createBoundedAdmission({
      policy: { global: { maxConcurrent: config.ssh.maxSessions } },
    });
  }

  /** Returns current byte counters for an active target SSH session, if still open. */
  sessionStats(sessionId: string): SshCloseStats | undefined {
    const session = this.sessions.get(sessionId);
    if (session === undefined) return undefined;
    return {
      callerToTargetBytes: session.callerToTargetBytes,
      targetToCallerBytes: session.targetToCallerBytes,
    };
  }

  /** Number of active or opening target SSH sessions bound to `laneId`. */
  activeCountForLane(laneId: string): number {
    let count = 0;
    for (const session of this.sessions.values()) {
      if (session.laneId === laneId) count += 1;
    }
    for (const pending of this.pending.values()) {
      if (pending.laneId === laneId) count += 1;
    }
    return count;
  }

  /**
   * Swaps live target SSH policy FIRST, then revokes any pending dials or active sessions whose
   * caller is no longer permitted (or all sessions if `enabled` became `false`).
   */
  updateConfig(nextSsh: NodeConfig['ssh']): void {
    this.ssh = nextSsh;
    const isAllowed = (caller: NodeId): boolean =>
      this.config.serves && this.ssh.enabled && this.ssh.allowCallers.includes(caller);
    for (const pending of [...this.pending.values()]) {
      if (!isAllowed(pending.from)) {
        pending.cancel(
          policyRefusal(
            !this.ssh.enabled
              ? `ssh is disabled on ${this.config.nodeId}`
              : `caller ${pending.from} is not allowed in ssh.allowCallers`,
          ),
        );
      }
    }
    for (const session of [...this.sessions.values()]) {
      if (!isAllowed(session.from)) {
        this.closeSession(
          session,
          'denied',
          !this.ssh.enabled
            ? `ssh was disabled on ${this.config.nodeId}`
            : `caller ${session.from} was removed from ssh.allowCallers`,
          true,
          'denied',
          'policy',
        );
      }
    }
  }

  /** Revokes pending and active SSH sessions for `caller` on a still-connected lane, sending `ssh:close`. */
  revokeCallerOnLane(laneId: string, caller: NodeId, detail: string): void {
    for (const pending of [...this.pending.values()]) {
      if (pending.laneId === laneId && pending.from === caller) {
        pending.cancel(policyRefusal(detail));
      }
    }
    for (const session of [...this.sessions.values()]) {
      if (session.laneId === laneId && session.from === caller) {
        this.closeSession(session, 'denied', detail, true, 'denied', 'policy');
      }
    }
  }

  activeCount(): number {
    return this.sessions.size + this.pending.size;
  }

  accept(
    laneId: string,
    request: SshAccept,
    transport: SshLaneTransport,
    acknowledge: (ack: SshTargetAck) => void,
  ): void {
    const { open, limits } = request;
    const refuse = (refused: Refused): void => {
      wireLogger.info('[wire] ssh target refused', {
        sessionId: open.sessionId,
        from: open.from,
        to: this.config.nodeId,
        callerProcess: open.callerProcess ?? null,
        refusal: refused.refusal,
        detail: refused.detail,
      });
      acknowledge({
        accepted: false,
        ...refused,
        initialWindowBytes: null,
      });
    };

    if (!this.config.serves) {
      refuse(policyRefusal(`${this.config.nodeId} does not serve incoming connections`));
      return;
    }
    if (!this.ssh.enabled) {
      refuse(policyRefusal(`ssh is disabled on ${this.config.nodeId}`));
      return;
    }
    if (!this.ssh.allowCallers.includes(open.from)) {
      refuse(policyRefusal(`caller ${open.from} is not allowed in ssh.allowCallers`));
      return;
    }
    if (this.sessions.has(open.sessionId) || this.pending.has(open.sessionId)) {
      refuse(requestRefusal(`duplicate ssh session id ${open.sessionId}`));
      return;
    }

    const admitted = this.admission.acquire();
    if (admitted.outcome === 'refused') {
      refuse(capacityRefusal(`target ${this.config.nodeId} ssh session limit reached`));
      return;
    }

    const port = this.ssh.port;
    const socket = createConnection({ host: '127.0.0.1', port });
    let settled = false;
    let bannerBuffer: Buffer<ArrayBufferLike> = Buffer.alloc(0);

    const failPending = (refused: Refused): void => {
      if (settled) return;
      settled = true;
      clearTimeout(connectTimer);
      this.pending.delete(open.sessionId);
      socket.removeAllListeners();
      socket.on('error', () => {});
      if (!socket.destroyed) socket.destroy();
      admitted.lease.release();
      refuse(refused);
    };

    // Bound loopback dial + SSH- banner check so a non-SSH or wedged listener never holds a slot.
    const connectTimer = setTimeout(() => {
      failPending(
        unclassifiedFailure(
          'exec',
          `timed out waiting for SSH banner from 127.0.0.1:${port} after ${SSH_LOOPBACK_CONNECT_TIMEOUT_MS}ms`,
        ),
      );
    }, SSH_LOOPBACK_CONNECT_TIMEOUT_MS);
    connectTimer.unref?.();

    this.pending.set(open.sessionId, {
      sessionId: open.sessionId,
      laneId,
      from: open.from,
      cancel: (refused) => failPending(refused),
    });

    const onBannerData = (chunk: Buffer): void => {
      if (settled) return;
      bannerBuffer =
        bannerBuffer.byteLength === 0 ? chunk : Buffer.concat([bannerBuffer, chunk]);
      const nlIndex = bannerBuffer.indexOf(0x0a);
      if (nlIndex < 0) {
        if (bannerBuffer.byteLength > MAX_SSH_BANNER_LINE_BYTES) {
          failPending(
            policyRefusal(
              `127.0.0.1:${port} did not send a valid SSH- identification line`,
            ),
          );
        }
        return;
      }

      if (nlIndex > MAX_SSH_BANNER_LINE_BYTES) {
        failPending(
          policyRefusal(
            `127.0.0.1:${port} sent an oversized identification line instead of SSH-`,
          ),
        );
        return;
      }

      const firstLine = bannerBuffer
        .subarray(0, nlIndex)
        .toString('utf8')
        .replace(/\r$/, '');
      if (!SSH_BANNER_PREFIX.test(firstLine)) {
        failPending(
          policyRefusal(
            `127.0.0.1:${port} is not an SSH server (banner did not start with SSH-)`,
          ),
        );
        return;
      }

      // Re-check live target policy after the async sshd banner arrives so a caller revoked
      // mid-connect never gets promoted to an open session.
      if (
        !this.config.serves ||
        !this.ssh.enabled ||
        !this.ssh.allowCallers.includes(open.from)
      ) {
        failPending(
          policyRefusal(
            !this.ssh.enabled
              ? `ssh is disabled on ${this.config.nodeId}`
              : `caller ${open.from} is not allowed in ssh.allowCallers`,
          ),
        );
        return;
      }

      // Verified SSH- server banner! Promote from pending to active session, acknowledge broker
      // BEFORE forwarding the banner bytes so the broker always registers the session first.
      settled = true;
      clearTimeout(connectTimer);
      this.pending.delete(open.sessionId);
      socket.pause();
      socket.removeListener('data', onBannerData);
      socket.removeListener('error', onPendingError);
      socket.removeListener('end', onPendingEnd);
      socket.removeListener('close', onPendingClose);

      const windowBytes = Math.min(limits.windowBytes, SSH_DEFAULT_WINDOW_BYTES);
      const effectiveChunkBytes = Math.min(limits.chunkBytes, windowBytes);
      const effectiveLimits: SshLimits = {
        ...limits,
        chunkBytes: effectiveChunkBytes,
        windowBytes,
        maxLifetimeMs: Math.min(limits.maxLifetimeMs, this.ssh.maxLifetimeMs),
        idleTimeoutMs: Math.min(limits.idleTimeoutMs, this.ssh.idleTimeoutMs),
      };
      const outboundCredit = createRemoteCreditWindow({
        capacity: effectiveLimits.windowBytes,
      });
      outboundCredit.grant(
        Math.min(open.initialWindowBytes, effectiveLimits.windowBytes),
      );
      const session: TargetSession = {
        sessionId: open.sessionId,
        laneId,
        from: open.from,
        callerProcess: open.callerProcess ?? null,
        limits: effectiveLimits,
        transport,
        socket,
        lease: admitted.lease,
        startedAtMs: Date.now(),
        outboundCredit,
        outboundQueue: [],
        outboundSeq: 0,
        expectedInboundSeq: 0,
        callerToTargetBytes: 0,
        targetToCallerBytes: 0,
        pendingInboundReplenishBytes: 0,
        inboundWindowThresholdBytes: Math.max(4_096, Math.floor(windowBytes / 4)),
        socketBackpressured: false,
        callerHalfClosed: false,
        targetHalfClosed: false,
        targetHalfCloseSent: false,
        lifetimeTimer: null,
        idleTimer: null,
      };
      this.enqueueOutbound(session, bannerBuffer);
      this.sessions.set(open.sessionId, session);
      this.bindSocket(session);
      this.armTimers(session);

      wireLogger.info('[wire] ssh session opened', {
        sessionId: open.sessionId,
        from: open.from,
        to: this.config.nodeId,
        callerProcess: open.callerProcess ?? null,
        port,
      });

      acknowledge({
        accepted: true,
        ...NOT_REFUSED,
        initialWindowBytes: windowBytes,
      });
      // Flush the already-read SSH- banner now that the broker ack is queued ahead of it.
      this.flushOutbound(session);
    };

    const onPendingError = (error: Error): void => {
      failPending(
        unclassifiedFailure(
          'exec',
          `failed to connect to local sshd on 127.0.0.1:${port}: ${error.message}`,
        ),
      );
    };

    const onPendingEnd = (): void => {
      failPending(
        policyRefusal(
          `127.0.0.1:${port} closed before sending an SSH- identification banner`,
        ),
      );
    };

    const onPendingClose = (): void => {
      failPending(
        unclassifiedFailure(
          'exec',
          `local sshd on 127.0.0.1:${port} closed during connect`,
        ),
      );
    };

    socket.once('connect', () => {
      if (settled) {
        socket.destroy();
        return;
      }
      // Disable Nagle so interactive keystrokes and SSH banner flush without 40ms coalescing.
      socket.setNoDelay(true);
    });
    socket.on('data', onBannerData);
    socket.once('error', onPendingError);
    socket.once('end', onPendingEnd);
    socket.once('close', onPendingClose);
  }

  data(laneId: string, frame: SshData): void {
    const session = this.sessions.get(frame.sessionId);
    if (session === undefined || session.laneId !== laneId) return;
    if (session.callerHalfClosed || frame.seq !== session.expectedInboundSeq) {
      this.closeSession(
        session,
        'protocol-error',
        'invalid inbound ssh frame order',
        true,
      );
      return;
    }
    session.expectedInboundSeq += 1;
    session.callerToTargetBytes += frame.bytes;
    this.resetIdleTimer(session);

    const ok = session.socket.write(frame.data);
    session.pendingInboundReplenishBytes += frame.bytes;
    if (!ok) {
      session.socketBackpressured = true;
      return;
    }
    this.maybeReplenishInbound(session);
  }

  window(laneId: string, frame: SshWindow): void {
    const session = this.sessions.get(frame.sessionId);
    if (session === undefined || session.laneId !== laneId) return;
    session.outboundCredit.grant(frame.creditBytes);
    this.flushOutbound(session);
  }

  halfClose(laneId: string, frame: SshHalfClose): void {
    const session = this.sessions.get(frame.sessionId);
    if (session === undefined || session.laneId !== laneId) return;
    if (session.callerHalfClosed) return;
    session.callerHalfClosed = true;
    if (!session.socket.destroyed) session.socket.end();
    if (session.callerHalfClosed && session.targetHalfCloseSent) {
      this.finishSession(session, 'completed', '');
    }
  }

  close(laneId: string, frame: SshClose): void {
    const pending = this.pending.get(frame.sessionId);
    if (pending !== undefined && pending.laneId === laneId) {
      pending.cancel(
        transportFailure(
          'lane-lost-after-dispatch',
          frame.detail ?? 'ssh closed during connect',
        ),
      );
      return;
    }
    const session = this.sessions.get(frame.sessionId);
    if (session === undefined || session.laneId !== laneId) return;
    this.finishSession(session, frame.reason, frame.detail ?? '');
  }

  disconnectLane(laneId: string): void {
    for (const pending of [...this.pending.values()]) {
      if (pending.laneId === laneId) {
        pending.cancel(
          transportFailure(
            'lane-lost-after-dispatch',
            `lane ${laneId} disconnected during ssh connect`,
          ),
        );
      }
    }
    for (const session of [...this.sessions.values()]) {
      if (session.laneId === laneId) {
        this.finishSession(session, 'disconnect', `lane ${laneId} disconnected`);
      }
    }
  }

  stop(): void {
    this.admission.stopAdmission();
    for (const pending of [...this.pending.values()]) {
      pending.cancel(
        transportFailure('lane-lost-after-dispatch', 'target agent shutting down'),
      );
    }
    for (const session of [...this.sessions.values()]) {
      this.closeSession(session, 'shutdown', 'target agent shutting down', true);
    }
  }

  private enqueueOutbound(session: TargetSession, chunk: Uint8Array): void {
    const maxChunk = Math.min(session.limits.chunkBytes, session.limits.windowBytes);
    for (let offset = 0; offset < chunk.byteLength; offset += maxChunk) {
      session.outboundQueue.push(
        copyBytes(chunk.subarray(offset, Math.min(chunk.byteLength, offset + maxChunk))),
      );
    }
  }

  private bindSocket(session: TargetSession): void {
    const { socket } = session;
    socket.on('data', (chunk: Buffer) => {
      if (!this.sessions.has(session.sessionId)) return;
      this.resetIdleTimer(session);
      this.enqueueOutbound(session, chunk);
      this.flushOutbound(session);
    });

    socket.on('drain', () => {
      if (!this.sessions.has(session.sessionId)) return;
      session.socketBackpressured = false;
      this.maybeReplenishInbound(session);
    });

    socket.on('end', () => {
      if (!this.sessions.has(session.sessionId)) return;
      session.targetHalfClosed = true;
      this.flushOutbound(session);
    });

    socket.on('error', (error: Error) => {
      if (!this.sessions.has(session.sessionId)) return;
      this.closeSession(session, 'target-closed', error.message, true);
    });

    socket.on('close', (hadError: boolean) => {
      if (!this.sessions.has(session.sessionId)) return;
      if (!hadError && session.targetHalfClosed) {
        if (session.targetHalfCloseSent && session.callerHalfClosed) {
          this.finishSession(session, 'completed', '');
        }
        return;
      }
      this.closeSession(session, 'target-closed', 'local sshd closed connection', true);
    });
  }

  private flushOutbound(session: TargetSession): void {
    while (session.outboundQueue.length > 0) {
      const next = session.outboundQueue[0];
      if (next === undefined) break;
      const avail = session.outboundCredit.available;
      if (avail <= 0) {
        if (!session.socket.destroyed) session.socket.pause();
        return;
      }
      const sendLen = Math.min(next.byteLength, avail, session.limits.chunkBytes);
      if (session.outboundCredit.spend(sendLen).outcome === 'refused') {
        if (!session.socket.destroyed) session.socket.pause();
        return;
      }
      let payload: Uint8Array<ArrayBuffer>;
      if (sendLen === next.byteLength) {
        session.outboundQueue.shift();
        payload = next;
      } else {
        payload = copyBytes(next.subarray(0, sendLen));
        session.outboundQueue[0] = copyBytes(next.subarray(sendLen));
      }
      const seq = session.outboundSeq;
      session.outboundSeq += 1;
      session.targetToCallerBytes += payload.byteLength;
      session.transport.data({
        sessionId: session.sessionId,
        seq,
        data: payload,
        bytes: payload.byteLength,
      });
    }
    if (session.outboundQueue.length === 0) {
      if (session.targetHalfClosed) {
        if (!session.targetHalfCloseSent) {
          session.targetHalfCloseSent = true;
          session.transport.halfClose({
            sessionId: session.sessionId,
            lastSeq: session.outboundSeq - 1,
          });
        }
        if (session.callerHalfClosed) {
          this.finishSession(session, 'completed', '');
        }
      } else if (!session.socket.destroyed) {
        session.socket.resume();
      }
    }
  }

  private maybeReplenishInbound(session: TargetSession): void {
    if (session.socketBackpressured) return;
    if (session.pendingInboundReplenishBytes < session.inboundWindowThresholdBytes)
      return;
    const creditBytes = session.pendingInboundReplenishBytes;
    session.pendingInboundReplenishBytes = 0;
    session.transport.window({
      sessionId: session.sessionId,
      creditBytes,
    });
  }

  private armTimers(session: TargetSession): void {
    session.lifetimeTimer = setTimeout(() => {
      this.closeSession(session, 'timeout', 'ssh session max lifetime reached', true);
    }, session.limits.maxLifetimeMs);
    session.lifetimeTimer.unref?.();
    this.resetIdleTimer(session);
  }

  private resetIdleTimer(session: TargetSession): void {
    clearTimer(session.idleTimer);
    session.idleTimer = setTimeout(() => {
      this.closeSession(
        session,
        'idle-timeout',
        'ssh session idle timeout reached',
        true,
      );
    }, session.limits.idleTimeoutMs);
    session.idleTimer.unref?.();
  }

  private finishSession(
    session: TargetSession,
    reason: SshCloseReason,
    detail: string,
  ): void {
    if (!this.sessions.delete(session.sessionId)) return;
    clearTimer(session.lifetimeTimer);
    clearTimer(session.idleTimer);
    session.lifetimeTimer = null;
    session.idleTimer = null;
    if (!session.socket.destroyed) session.socket.destroy();
    session.lease.release();
    wireLogger.info('[wire] ssh session closed', {
      sessionId: session.sessionId,
      from: session.from,
      to: this.config.nodeId,
      callerProcess: session.callerProcess,
      durationMs: Math.max(0, Date.now() - session.startedAtMs),
      callerToTargetBytes: session.callerToTargetBytes,
      targetToCallerBytes: session.targetToCallerBytes,
      reason,
      detail,
    });
  }

  private closeSession(
    session: TargetSession,
    reason: SshCloseReason,
    detail: string,
    notifyBroker: boolean,
    failure?: SshClose['failure'],
    refusal?: SshClose['refusal'],
  ): void {
    const stats: SshCloseStats = {
      callerToTargetBytes: session.callerToTargetBytes,
      targetToCallerBytes: session.targetToCallerBytes,
    };
    this.finishSession(session, reason, detail);
    if (notifyBroker) {
      session.transport.close(
        {
          sessionId: session.sessionId,
          reason,
          ...(failure === undefined ? {} : { failure }),
          ...(refusal === undefined ? {} : { refusal }),
          ...(detail === '' ? {} : { detail }),
        },
        stats,
      );
    }
  }
}
