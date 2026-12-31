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
  SSH_DEFAULT_CHUNK_BYTES,
  type SshAccept,
  type SshAdmission,
  type SshClose,
  type SshCloseReason,
  type SshData,
  type SshHalfClose,
  type SshLimits,
  type SshOpen,
  type SshTargetAck,
  type SshWindow,
} from '../../../contracts/src/protocol/ssh.ts';
import type { BrokerConfig } from '../config/broker.ts';

/** Bound on waiting for the target agent's `ssh:accept` ack (loopback TCP connect to sshd). */
const SSH_ACCEPT_TIMEOUT_MS = 15_000;

interface PendingSshOpen {
  readonly open: SshOpen;
  readonly callerSocketId: string;
  readonly targetSocketId: string;
  readonly leases: BoundedOperationLease[];
  abortedReason: string | null;
  cancel(refused: Refused, targetCloseReason: SshCloseReason): void;
  timer: ReturnType<typeof setTimeout>;
}

interface SshSessionState {
  readonly open: SshOpen;
  readonly limits: SshLimits;
  readonly callerSocketId: string;
  readonly targetSocketId: string;
  readonly leases: BoundedOperationLease[];
  readonly startedAtMs: number;
  /** Bytes the target allowed the caller to send without further `ssh:window`. */
  readonly callerToTargetCredit: RemoteCreditWindow;
  /** Bytes the caller allowed the target to send without further `ssh:window`. */
  readonly targetToCallerCredit: RemoteCreditWindow;
  nextCallerSeq: number;
  nextTargetSeq: number;
  callerToTargetBytes: number;
  targetToCallerBytes: number;
  callerHalfClosed: boolean;
  targetHalfClosed: boolean;
  lifetimeTimer: ReturnType<typeof setTimeout> | null;
  idleTimer: ReturnType<typeof setTimeout> | null;
  callerSlowTimer: ReturnType<typeof setTimeout> | null;
  targetSlowTimer: ReturnType<typeof setTimeout> | null;
}

export interface SshSink {
  accept(
    socketId: string,
    request: SshAccept,
    acknowledge: (ack: SshTargetAck) => void,
  ): void;
  data(socketId: string, frame: SshData): void;
  window(socketId: string, frame: SshWindow): void;
  halfClose(socketId: string, frame: SshHalfClose): void;
  close(socketId: string, frame: SshClose): void;
  auditOpen(event: {
    sessionId: string;
    from: NodeId;
    to: NodeId;
    callerProcess: SshOpen['callerProcess'] | null;
    accepted: boolean;
    refusal: Refused['refusal'];
    transportCause: Refused['transportCause'];
    detail: string;
  }): void;
  auditClose(event: {
    sessionId: string;
    from: NodeId;
    to: NodeId;
    callerProcess: SshOpen['callerProcess'] | null;
    durationMs: number;
    callerToTargetBytes: number;
    targetToCallerBytes: number;
    reason: SshCloseReason;
    detail: string;
  }): void;
}

function releaseLeases(leases: readonly BoundedOperationLease[]): void {
  for (const lease of leases) lease.release();
}

function clearTimer(timer: ReturnType<typeof setTimeout> | null): void {
  if (timer !== null) clearTimeout(timer);
}

/**
 * Stateless broker-side forwarder for the narrow SSH byte-stream exception (ADR 0015).
 *
 * Enforces per-pair (default 4), per-target (default 16) and global (default 64) session ceilings,
 * dual independent credit windows, socket-bound sender verification (never trusting a frame field),
 * finite lifetime/idle/slow-consumer deadlines, and metadata-only audit logging.
 */
export class SshRouter {
  private readonly sessions = new Map<string, SshSessionState>();
  private readonly pending = new Map<string, PendingSshOpen>();
  private readonly global;
  private readonly targets;
  private readonly pairs;

  constructor(
    private readonly admission: BrokerConfig['admission'],
    private readonly sink: SshSink,
    declaredNodes = 1,
  ) {
    const keys = Math.max(1, declaredNodes);
    this.global = createBoundedAdmission({
      policy: { global: { maxConcurrent: admission.maxSshSessionsTotal } },
    });
    this.targets = createBoundedAdmission({
      policy: {
        global: { maxConcurrent: admission.maxSshSessionsPerTarget * keys },
        perKey: { maxKeys: keys, maxConcurrent: admission.maxSshSessionsPerTarget },
      },
    });
    this.pairs = createBoundedAdmission({
      policy: {
        global: { maxConcurrent: admission.maxSshSessionsPerPair * keys * keys },
        perKey: { maxKeys: keys * keys, maxConcurrent: admission.maxSshSessionsPerPair },
      },
    });
  }

  activeCount(): number {
    return this.sessions.size;
  }

  open(
    open: SshOpen,
    callerSocketId: string,
    targetSocketId: string,
    acknowledge: (admission: SshAdmission) => void,
    /** Re-checked after the async target accept ACK so a grant revoked mid-handshake never stays open. */
    isStillAllowed?: () => boolean,
  ): void {
    const refuse = (refused: Refused): void => {
      this.sink.auditOpen({
        sessionId: open.sessionId,
        from: open.from,
        to: open.to,
        callerProcess: open.callerProcess ?? null,
        accepted: false,
        refusal: refused.refusal,
        transportCause: refused.transportCause,
        detail: refused.detail,
      });
      acknowledge({
        accepted: false,
        ...refused,
        limits: null,
        targetInitialWindowBytes: null,
      });
    };

    if (this.sessions.has(open.sessionId) || this.pending.has(open.sessionId)) {
      refuse(requestRefusal(`duplicate ssh session id ${open.sessionId}`));
      return;
    }

    const leases: BoundedOperationLease[] = [];
    const globalLease = this.global.acquire();
    if (globalLease.outcome === 'refused') {
      refuse(capacityRefusal('broker ssh session capacity exceeded'));
      return;
    }
    leases.push(globalLease.lease);

    const targetLease = this.targets.acquire(open.to);
    if (targetLease.outcome === 'refused') {
      releaseLeases(leases);
      refuse(capacityRefusal(`target ${open.to} ssh session capacity exceeded`));
      return;
    }
    leases.push(targetLease.lease);

    const pairKey = `${open.from}:${open.to}`;
    const pairLease = this.pairs.acquire(pairKey);
    if (pairLease.outcome === 'refused') {
      releaseLeases(leases);
      refuse(
        capacityRefusal(`ssh session limit exceeded for ${open.from} -> ${open.to}`),
      );
      return;
    }
    leases.push(pairLease.lease);

    const effectiveLifetimeMs = Math.min(
      this.admission.sshMaxLifetimeMs,
      open.maxLifetimeMs ?? this.admission.sshMaxLifetimeMs,
    );
    const limits: SshLimits = {
      chunkBytes: Math.min(SSH_DEFAULT_CHUNK_BYTES, this.admission.sshWindowBytes),
      windowBytes: this.admission.sshWindowBytes,
      maxLifetimeMs: effectiveLifetimeMs,
      idleTimeoutMs: this.admission.sshIdleTimeoutMs,
      slowConsumerTimeoutMs: this.admission.sshSlowConsumerTimeoutMs,
    };

    let settled = false;
    let cancelReason: SshCloseReason = 'timeout';
    const cancelPending = (refused: Refused, targetCloseReason: SshCloseReason): void => {
      if (settled) return;
      settled = true;
      cancelReason = targetCloseReason;
      clearTimeout(entry.timer);
      this.pending.delete(open.sessionId);
      releaseLeases(leases);
      this.sink.close(targetSocketId, {
        sessionId: open.sessionId,
        reason: targetCloseReason,
        ...(refused.failure === 'none' ? {} : { failure: refused.failure }),
        ...(refused.refusal === 'none' ? {} : { refusal: refused.refusal }),
        detail: refused.detail,
      });
      refuse(refused);
    };

    const entry: PendingSshOpen = {
      open,
      callerSocketId,
      targetSocketId,
      leases,
      abortedReason: null,
      cancel: cancelPending,
      // Bound target accept handshake so a hung target never holds admission leases indefinitely.
      timer: setTimeout(() => {
        cancelPending(
          unclassifiedFailure(
            'timeout',
            `target ${open.to} did not accept ssh session within ${SSH_ACCEPT_TIMEOUT_MS}ms`,
          ),
          'timeout',
        );
      }, SSH_ACCEPT_TIMEOUT_MS),
    };
    entry.timer.unref?.();
    this.pending.set(open.sessionId, entry);

    this.sink.accept(targetSocketId, { open, limits }, (targetAck) => {
      if (settled) {
        if (targetAck.accepted) {
          this.sink.close(targetSocketId, {
            sessionId: open.sessionId,
            reason: cancelReason,
            detail: 'ssh:accept arrived after handshake was cancelled or revoked',
          });
        }
        return;
      }
      settled = true;
      clearTimeout(entry.timer);
      this.pending.delete(open.sessionId);

      if (entry.abortedReason !== null) {
        releaseLeases(leases);
        if (targetAck.accepted) {
          this.sink.close(targetSocketId, {
            sessionId: open.sessionId,
            reason: 'disconnect',
            detail: entry.abortedReason,
          });
        }
        refuse(transportFailure('lane-lost-after-dispatch', entry.abortedReason));
        return;
      }

      if (!targetAck.accepted || targetAck.initialWindowBytes === null) {
        releaseLeases(leases);
        const refused: Refused = {
          failure: targetAck.failure,
          refusal: targetAck.refusal,
          retryAfterMs: targetAck.retryAfterMs,
          transportCause: targetAck.transportCause,
          detail: targetAck.detail || `target ${open.to} refused ssh session`,
        };
        refuse(refused);
        return;
      }

      if (isStillAllowed !== undefined && !isStillAllowed()) {
        releaseLeases(leases);
        this.sink.close(targetSocketId, {
          sessionId: open.sessionId,
          reason: 'denied',
          failure: 'denied',
          refusal: 'policy',
          detail: 'ssh grant revoked',
        });
        refuse(policyRefusal('ssh grant revoked'));
        return;
      }

      const targetInitialWindowBytes = Math.min(
        targetAck.initialWindowBytes,
        limits.windowBytes,
      );
      const callerInitialWindowBytes = Math.min(
        open.initialWindowBytes,
        limits.windowBytes,
      );
      const callerToTargetCredit = createRemoteCreditWindow({
        capacity: limits.windowBytes,
      });
      callerToTargetCredit.grant(targetInitialWindowBytes);
      const targetToCallerCredit = createRemoteCreditWindow({
        capacity: limits.windowBytes,
      });
      targetToCallerCredit.grant(callerInitialWindowBytes);
      const state: SshSessionState = {
        open,
        limits,
        callerSocketId,
        targetSocketId,
        leases,
        startedAtMs: Date.now(),
        callerToTargetCredit,
        targetToCallerCredit,
        nextCallerSeq: 0,
        nextTargetSeq: 0,
        callerToTargetBytes: 0,
        targetToCallerBytes: 0,
        callerHalfClosed: false,
        targetHalfClosed: false,
        lifetimeTimer: null,
        idleTimer: null,
        callerSlowTimer: null,
        targetSlowTimer: null,
      };
      this.sessions.set(open.sessionId, state);
      this.armLifecycleTimers(state);
      this.sink.auditOpen({
        sessionId: open.sessionId,
        from: open.from,
        to: open.to,
        callerProcess: open.callerProcess ?? null,
        accepted: true,
        refusal: 'none',
        transportCause: null,
        detail: '',
      });
      acknowledge({
        accepted: true,
        ...NOT_REFUSED,
        limits,
        targetInitialWindowBytes,
      });
    });
  }

  data(socketId: string, frame: SshData): void {
    const state = this.sessions.get(frame.sessionId);
    if (state === undefined) return;
    const side = this.sideOf(state, socketId);
    if (side === null) return;

    const fromCaller = side === 'caller';
    if (fromCaller ? state.callerHalfClosed : state.targetHalfClosed) {
      this.terminate(state, 'protocol-error', 'data received after half-close', 'both');
      return;
    }
    const expectedSeq = fromCaller ? state.nextCallerSeq : state.nextTargetSeq;
    if (frame.seq !== expectedSeq) {
      this.terminate(
        state,
        'protocol-error',
        `unexpected ssh sequence ${frame.seq} (expected ${expectedSeq})`,
        'both',
      );
      return;
    }
    if (frame.bytes > state.limits.chunkBytes) {
      this.terminate(
        state,
        'protocol-error',
        'ssh chunk exceeds negotiated limit',
        'both',
      );
      return;
    }

    const credit = fromCaller ? state.callerToTargetCredit : state.targetToCallerCredit;
    if (credit.spend(frame.bytes).outcome === 'refused') {
      this.terminate(state, 'protocol-error', 'ssh credit window exceeded', 'both');
      return;
    }
    if (fromCaller) {
      state.nextCallerSeq += 1;
      state.callerToTargetBytes += frame.bytes;
    } else {
      state.nextTargetSeq += 1;
      state.targetToCallerBytes += frame.bytes;
    }

    // Arm slow-consumer timer whenever remaining credit drops below one chunk (and <= 25% of
    // window) so a stalled reader cannot pin a session with a small unspendable tail of credit.
    const stallThreshold = this.stallThresholdOf(state);
    if (credit.available < stallThreshold) {
      this.armSlowTimer(state, fromCaller ? 'target' : 'caller');
    }
    this.resetIdleTimer(state);
    this.sink.data(fromCaller ? state.targetSocketId : state.callerSocketId, frame);
  }

  window(socketId: string, frame: SshWindow): void {
    const state = this.sessions.get(frame.sessionId);
    if (state === undefined) return;
    const side = this.sideOf(state, socketId);
    if (side === null) return;

    // Credit sent by target replenishes caller->target; credit sent by caller replenishes target->caller.
    const credit =
      side === 'target' ? state.callerToTargetCredit : state.targetToCallerCredit;
    credit.grant(frame.creditBytes);
    const stallThreshold = this.stallThresholdOf(state);
    if (side === 'target') {
      clearTimer(state.targetSlowTimer);
      state.targetSlowTimer = null;
      if (credit.available < stallThreshold) this.armSlowTimer(state, 'target');
    } else {
      clearTimer(state.callerSlowTimer);
      state.callerSlowTimer = null;
      if (credit.available < stallThreshold) this.armSlowTimer(state, 'caller');
    }
    this.sink.window(
      side === 'caller' ? state.targetSocketId : state.callerSocketId,
      frame,
    );
  }

  halfClose(socketId: string, frame: SshHalfClose): void {
    const state = this.sessions.get(frame.sessionId);
    if (state === undefined) return;
    const side = this.sideOf(state, socketId);
    if (side === null) return;

    if (side === 'caller') {
      if (state.callerHalfClosed) return;
      state.callerHalfClosed = true;
      this.sink.halfClose(state.targetSocketId, frame);
    } else {
      if (state.targetHalfClosed) return;
      state.targetHalfClosed = true;
      this.sink.halfClose(state.callerSocketId, frame);
    }

    if (state.callerHalfClosed && state.targetHalfClosed) {
      this.finish(state, 'completed', '');
    }
  }

  close(socketId: string, frame: SshClose): void {
    const state = this.sessions.get(frame.sessionId);
    if (state === undefined) return;
    const side = this.sideOf(state, socketId);
    if (side === null) return;

    const peerSocket = side === 'caller' ? state.targetSocketId : state.callerSocketId;
    this.finish(state, frame.reason, frame.detail ?? '');
    this.sink.close(peerSocket, frame);
  }

  disconnect(socketId: string): void {
    for (const entry of this.pending.values()) {
      if (entry.callerSocketId === socketId || entry.targetSocketId === socketId) {
        entry.abortedReason = 'peer disconnected during ssh handshake';
      }
    }
    for (const state of [...this.sessions.values()]) {
      if (state.callerSocketId === socketId) {
        this.terminate(state, 'disconnect', 'caller disconnected', 'target');
      } else if (state.targetSocketId === socketId) {
        this.terminate(state, 'disconnect', 'target disconnected', 'caller');
      }
    }
  }

  revokeDisallowed(allowed: (caller: NodeId, target: NodeId) => boolean): void {
    for (const entry of [...this.pending.values()]) {
      if (!allowed(entry.open.from, entry.open.to)) {
        entry.cancel(policyRefusal('ssh grant revoked'), 'denied');
      }
    }
    for (const state of [...this.sessions.values()]) {
      if (!allowed(state.open.from, state.open.to)) {
        this.terminate(state, 'denied', 'ssh grant revoked', 'both', 'denied', 'policy');
      }
    }
  }

  private stallThresholdOf(state: SshSessionState): number {
    return Math.min(
      state.limits.chunkBytes,
      Math.max(1, Math.floor(state.limits.windowBytes / 4)),
    );
  }

  stop(): void {
    this.global.stopAdmission();
    this.targets.stopAdmission();
    this.pairs.stopAdmission();
    for (const entry of [...this.pending.values()]) {
      clearTimeout(entry.timer);
      releaseLeases(entry.leases);
      this.pending.delete(entry.open.sessionId);
    }
    for (const state of [...this.sessions.values()]) {
      this.terminate(state, 'shutdown', 'broker shutting down', 'both');
    }
  }

  private sideOf(state: SshSessionState, socketId: string): 'caller' | 'target' | null {
    if (socketId === state.callerSocketId) return 'caller';
    if (socketId === state.targetSocketId) return 'target';
    return null;
  }

  private armLifecycleTimers(state: SshSessionState): void {
    // Finite ADR 0009 lifetime ceiling (default 24h) prevents immortal sessions.
    state.lifetimeTimer = setTimeout(() => {
      this.terminate(
        state,
        'timeout',
        'ssh session max lifetime reached',
        'both',
        'timeout',
      );
    }, state.limits.maxLifetimeMs);
    state.lifetimeTimer.unref?.();
    this.resetIdleTimer(state);
  }

  private resetIdleTimer(state: SshSessionState): void {
    clearTimer(state.idleTimer);
    // Idle timeout (default 1h) reclaims abandoned sessions; active ssh sends ServerAliveInterval.
    state.idleTimer = setTimeout(() => {
      this.terminate(
        state,
        'idle-timeout',
        'ssh session idle timeout reached',
        'both',
        'timeout',
      );
    }, state.limits.idleTimeoutMs);
    state.idleTimer.unref?.();
  }

  private armSlowTimer(state: SshSessionState, slowSide: 'caller' | 'target'): void {
    const existing =
      slowSide === 'caller' ? state.callerSlowTimer : state.targetSlowTimer;
    if (existing !== null) return;
    const timer = setTimeout(() => {
      this.terminate(
        state,
        'slow-consumer',
        `${slowSide} stopped replenishing ssh credit window`,
        'both',
        'timeout',
      );
    }, state.limits.slowConsumerTimeoutMs);
    timer.unref?.();
    if (slowSide === 'caller') state.callerSlowTimer = timer;
    else state.targetSlowTimer = timer;
  }

  private finish(state: SshSessionState, reason: SshCloseReason, detail: string): void {
    if (!this.sessions.delete(state.open.sessionId)) return;
    clearTimer(state.lifetimeTimer);
    clearTimer(state.idleTimer);
    clearTimer(state.callerSlowTimer);
    clearTimer(state.targetSlowTimer);
    state.lifetimeTimer = null;
    state.idleTimer = null;
    state.callerSlowTimer = null;
    state.targetSlowTimer = null;
    releaseLeases(state.leases);
    this.sink.auditClose({
      sessionId: state.open.sessionId,
      from: state.open.from,
      to: state.open.to,
      callerProcess: state.open.callerProcess ?? null,
      durationMs: Math.max(0, Date.now() - state.startedAtMs),
      callerToTargetBytes: state.callerToTargetBytes,
      targetToCallerBytes: state.targetToCallerBytes,
      reason,
      detail,
    });
  }

  private terminate(
    state: SshSessionState,
    reason: SshCloseReason,
    detail: string,
    notify: 'caller' | 'target' | 'both',
    failure?: SshClose['failure'],
    refusal?: SshClose['refusal'],
  ): void {
    this.finish(state, reason, detail);
    const frame: SshClose = {
      sessionId: state.open.sessionId,
      reason,
      ...(failure === undefined ? {} : { failure }),
      ...(refusal === undefined ? {} : { refusal }),
      ...(detail === '' ? {} : { detail }),
    };
    if (notify === 'caller' || notify === 'both') {
      this.sink.close(state.callerSocketId, frame);
    }
    if (notify === 'target' || notify === 'both') {
      this.sink.close(state.targetSocketId, frame);
    }
  }
}
