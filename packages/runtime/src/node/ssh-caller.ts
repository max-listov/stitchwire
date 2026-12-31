import { createRemoteCreditWindow, type RemoteCreditWindow } from 'stitchkit/application';
import {
  type Refused,
  transportFailure,
  unclassifiedFailure,
} from '../../../contracts/src/protocol/failure.ts';
import { type NodeId, nowIso } from '../../../contracts/src/protocol/identity.ts';
import {
  SSH_DEFAULT_WINDOW_BYTES,
  type SshAdmission,
  type SshClose,
  type SshCloseReason,
  type SshData,
  type SshHalfClose,
  type SshLimits,
  type SshOpen,
  type SshWindow,
} from '../../../contracts/src/protocol/ssh.ts';
import type { CallerProcess } from '../../../contracts/src/service/contracts.ts';

export interface SshCallerOpenRequest {
  readonly to: NodeId;
  readonly callerProcess?: CallerProcess;
  readonly maxLifetimeMs?: number;
  readonly timeoutMs?: number;
}

export interface SshCallerCallbacks {
  onData(chunk: Uint8Array): void;
  onDrain(): void;
  onHalfClose(): void;
  onClose(reason: SshCloseReason, detail: string): void;
}

export interface SshCallerSession {
  readonly sessionId: string;
  readonly limits: SshLimits;
  /** Enqueues raw bytes to the remote sshd; returns false when remote credit is exhausted. */
  send(chunk: Uint8Array): boolean;
  /** Marks bytes written to the local ssh-proxy socket so `ssh:window` credit can be replenished. */
  replenish(bytes: number): void;
  /** Sends `ssh:half-close` once all queued outbound bytes have flushed. */
  halfClose(): void;
  /** Immediately terminates the session and notifies the broker. */
  close(reason?: SshCloseReason, detail?: string): void;
}

export type SshCallerOpenResult =
  | { readonly ok: true; readonly session: SshCallerSession }
  | { readonly ok: false; readonly refused: Refused };

export interface SshCallerTransport {
  open(message: SshOpen, acknowledge: (ack: SshAdmission) => void): boolean;
  data(frame: SshData): void;
  window(frame: SshWindow): void;
  halfClose(frame: SshHalfClose): void;
  close(frame: SshClose): void;
}

interface ActiveCallerSession {
  readonly sessionId: string;
  readonly limits: SshLimits;
  readonly callbacks: SshCallerCallbacks;
  readonly transport: SshCallerTransport;
  readonly outboundCredit: RemoteCreditWindow;
  readonly outboundQueue: Array<Uint8Array<ArrayBuffer>>;
  outboundSeq: number;
  expectedInboundSeq: number;
  pendingInboundReplenishBytes: number;
  readonly inboundWindowThresholdBytes: number;
  callerHalfClosed: boolean;
  callerHalfCloseSent: boolean;
  targetHalfClosed: boolean;
  pausedForCredit: boolean;
}

interface PendingOpen {
  resolve(result: SshCallerOpenResult): void;
  timer: ReturnType<typeof setTimeout>;
  settled: boolean;
}

/**
 * Caller-side SSH session state on one broker lane (ADR 0015).
 *
 * Manages `ssh:open` admission, dual-direction credit flow control (`RemoteCreditWindow`),
 * ordered `ssh:data` delivery without ack coalescing, half-close (`ssh:half-close`), and instant
 * teardown on lane disconnect or remote `ssh:close`.
 */
export class SshCallerManager {
  private readonly sessions = new Map<string, ActiveCallerSession>();
  private readonly pending = new Map<string, PendingOpen>();

  constructor(private readonly nodeId: NodeId) {}

  open(
    request: SshCallerOpenRequest,
    transport: SshCallerTransport,
    callbacks: SshCallerCallbacks,
    brokerProtocolVersion: number | null,
    minProtocolVersion: number,
  ): Promise<SshCallerOpenResult> {
    if (brokerProtocolVersion !== null && brokerProtocolVersion < minProtocolVersion) {
      return Promise.resolve({
        ok: false,
        refused: unclassifiedFailure(
          'rejected',
          `unsupported: broker speaks protocol ${brokerProtocolVersion}; ssh requires protocol ${minProtocolVersion}`,
        ),
      });
    }

    const sessionId = crypto.randomUUID();
    const message: SshOpen = {
      sessionId,
      ts: nowIso(),
      from: this.nodeId,
      to: request.to,
      ...(request.callerProcess === undefined
        ? {}
        : { callerProcess: request.callerProcess }),
      initialWindowBytes: SSH_DEFAULT_WINDOW_BYTES,
      ...(request.maxLifetimeMs === undefined
        ? {}
        : { maxLifetimeMs: request.maxLifetimeMs }),
    };

    const timeoutMs = Math.max(1_000, request.timeoutMs ?? 20_000);
    return new Promise<SshCallerOpenResult>((resolve) => {
      const pending: PendingOpen = {
        resolve,
        settled: false,
        // Bound handshake wait so a silent broker never hangs `ssh-proxy`.
        timer: setTimeout(() => {
          if (pending.settled) return;
          pending.settled = true;
          this.pending.delete(sessionId);
          resolve({
            ok: false,
            refused: transportFailure(
              'acknowledgement-timeout',
              `ssh:open timed out after ${timeoutMs}ms`,
            ),
          });
        }, timeoutMs),
      };
      pending.timer.unref?.();
      this.pending.set(sessionId, pending);

      const emitted = transport.open(message, (ack) => {
        if (pending.settled) {
          if (ack.accepted) {
            transport.close({
              sessionId,
              reason: 'timeout',
              detail: 'ssh:open ack arrived after caller timeout',
            });
          }
          return;
        }
        pending.settled = true;
        clearTimeout(pending.timer);
        this.pending.delete(sessionId);

        if (
          !ack.accepted ||
          ack.limits === null ||
          ack.targetInitialWindowBytes === null
        ) {
          resolve({
            ok: false,
            refused: {
              failure: ack.failure,
              refusal: ack.refusal,
              retryAfterMs: ack.retryAfterMs,
              transportCause: ack.transportCause,
              detail: ack.detail || 'ssh session refused by broker or target',
            },
          });
          return;
        }

        const outboundCredit = createRemoteCreditWindow({
          capacity: ack.limits.windowBytes,
        });
        outboundCredit.grant(ack.targetInitialWindowBytes);
        const state: ActiveCallerSession = {
          sessionId,
          limits: ack.limits,
          callbacks,
          transport,
          outboundCredit,
          outboundQueue: [],
          outboundSeq: 0,
          expectedInboundSeq: 0,
          pendingInboundReplenishBytes: 0,
          inboundWindowThresholdBytes: Math.max(
            4_096,
            Math.floor(Math.min(SSH_DEFAULT_WINDOW_BYTES, ack.limits.windowBytes) / 4),
          ),
          callerHalfClosed: false,
          callerHalfCloseSent: false,
          targetHalfClosed: false,
          pausedForCredit: false,
        };
        this.sessions.set(sessionId, state);

        const handle: SshCallerSession = {
          sessionId,
          limits: ack.limits,
          send: (chunk) => this.send(state, chunk),
          replenish: (bytes) => this.replenish(state, bytes),
          halfClose: () => this.requestHalfClose(state),
          close: (reason = 'caller-closed', detail = '') =>
            this.closeLocal(state, reason, detail),
        };
        resolve({ ok: true, session: handle });
      });

      if (!emitted && !pending.settled) {
        pending.settled = true;
        clearTimeout(pending.timer);
        this.pending.delete(sessionId);
        resolve({
          ok: false,
          refused: transportFailure(
            'no-connected-lane',
            'broker lane is not connected for ssh:open',
          ),
        });
      }
    });
  }

  data(frame: SshData): boolean {
    const state = this.sessions.get(frame.sessionId);
    if (state === undefined) return false;
    if (state.targetHalfClosed || frame.seq !== state.expectedInboundSeq) {
      this.closeLocal(state, 'protocol-error', 'invalid inbound ssh frame order');
      return true;
    }
    state.expectedInboundSeq += 1;
    state.callbacks.onData(frame.data);
    return true;
  }

  window(frame: SshWindow): boolean {
    const state = this.sessions.get(frame.sessionId);
    if (state === undefined) return false;
    state.outboundCredit.grant(frame.creditBytes);
    this.flushOutbound(state);
    return true;
  }

  halfClose(frame: SshHalfClose): boolean {
    const state = this.sessions.get(frame.sessionId);
    if (state === undefined) return false;
    if (state.targetHalfClosed) return true;
    state.targetHalfClosed = true;
    state.callbacks.onHalfClose();
    if (state.callerHalfCloseSent && state.targetHalfClosed) {
      this.sessions.delete(state.sessionId);
      state.callbacks.onClose('completed', '');
    }
    return true;
  }

  close(frame: SshClose): boolean {
    const state = this.sessions.get(frame.sessionId);
    if (state === undefined) return false;
    this.sessions.delete(frame.sessionId);
    state.callbacks.onClose(frame.reason, frame.detail ?? '');
    return true;
  }

  disconnect(): void {
    for (const [id, pending] of [...this.pending.entries()]) {
      if (pending.settled) continue;
      pending.settled = true;
      clearTimeout(pending.timer);
      this.pending.delete(id);
      pending.resolve({
        ok: false,
        refused: transportFailure(
          'lane-lost-after-dispatch',
          'broker lane disconnected during ssh:open',
        ),
      });
    }
    for (const state of [...this.sessions.values()]) {
      this.sessions.delete(state.sessionId);
      state.callbacks.onClose('disconnect', 'lost broker lane during ssh session');
    }
  }

  stop(): void {
    for (const [id, pending] of [...this.pending.entries()]) {
      if (pending.settled) continue;
      pending.settled = true;
      clearTimeout(pending.timer);
      this.pending.delete(id);
      pending.resolve({
        ok: false,
        refused: transportFailure(
          'lane-lost-after-dispatch',
          'local agent is shutting down',
        ),
      });
    }
    for (const state of [...this.sessions.values()]) {
      this.closeLocal(state, 'shutdown', 'local agent is shutting down');
    }
  }

  private send(state: ActiveCallerSession, chunk: Uint8Array): boolean {
    if (!this.sessions.has(state.sessionId) || state.callerHalfClosed) return false;
    const maxChunk = Math.min(state.limits.chunkBytes, state.limits.windowBytes);
    for (let offset = 0; offset < chunk.byteLength; offset += maxChunk) {
      const slice = chunk.subarray(offset, Math.min(chunk.byteLength, offset + maxChunk));
      const owned = new Uint8Array(slice.byteLength);
      owned.set(slice);
      state.outboundQueue.push(owned);
    }
    this.flushOutbound(state);
    return !state.pausedForCredit;
  }

  private flushOutbound(state: ActiveCallerSession): void {
    while (state.outboundQueue.length > 0) {
      const next = state.outboundQueue[0];
      if (next === undefined) break;
      const avail = state.outboundCredit.available;
      if (avail <= 0) {
        state.pausedForCredit = true;
        return;
      }
      const sendLen = Math.min(next.byteLength, avail, state.limits.chunkBytes);
      if (state.outboundCredit.spend(sendLen).outcome === 'refused') {
        state.pausedForCredit = true;
        return;
      }
      let payload: Uint8Array<ArrayBuffer>;
      if (sendLen === next.byteLength) {
        state.outboundQueue.shift();
        payload = next;
      } else {
        payload = new Uint8Array(sendLen);
        payload.set(next.subarray(0, sendLen));
        const rest = new Uint8Array(next.byteLength - sendLen);
        rest.set(next.subarray(sendLen));
        state.outboundQueue[0] = rest;
      }
      const seq = state.outboundSeq;
      state.outboundSeq += 1;
      state.transport.data({
        sessionId: state.sessionId,
        seq,
        data: payload,
        bytes: payload.byteLength,
      });
    }
    if (state.pausedForCredit) {
      state.pausedForCredit = false;
      state.callbacks.onDrain();
    }
    if (state.callerHalfClosed && !state.callerHalfCloseSent) {
      state.callerHalfCloseSent = true;
      state.transport.halfClose({
        sessionId: state.sessionId,
        lastSeq: state.outboundSeq - 1,
      });
      if (state.targetHalfClosed) {
        this.sessions.delete(state.sessionId);
        state.callbacks.onClose('completed', '');
      }
    }
  }

  private replenish(state: ActiveCallerSession, bytes: number): void {
    if (!this.sessions.has(state.sessionId) || bytes <= 0) return;
    state.pendingInboundReplenishBytes += bytes;
    if (state.pendingInboundReplenishBytes < state.inboundWindowThresholdBytes) return;
    const creditBytes = state.pendingInboundReplenishBytes;
    state.pendingInboundReplenishBytes = 0;
    state.transport.window({
      sessionId: state.sessionId,
      creditBytes,
    });
  }

  private requestHalfClose(state: ActiveCallerSession): void {
    if (!this.sessions.has(state.sessionId) || state.callerHalfClosed) return;
    state.callerHalfClosed = true;
    this.flushOutbound(state);
  }

  private closeLocal(
    state: ActiveCallerSession,
    reason: SshCloseReason,
    detail: string,
  ): void {
    if (!this.sessions.delete(state.sessionId)) return;
    state.transport.close({
      sessionId: state.sessionId,
      reason,
      ...(detail === '' ? {} : { detail }),
    });
    state.callbacks.onClose(reason, detail);
  }
}
