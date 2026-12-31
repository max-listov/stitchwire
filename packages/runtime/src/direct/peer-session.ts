import type { BoundedAdmission } from 'stitchkit/application';
import type { LocalStreamRequest } from '../../../contracts/src/door/requests.ts';
import { transportFailure } from '../../../contracts/src/protocol/failure.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import {
  WIRE_PROTOCOL_CALLER_PROCESS_VERSION,
  WIRE_PROTOCOL_VERSION,
} from '../../../contracts/src/protocol/protocol-version.ts';
import type { SshAdmission } from '../../../contracts/src/protocol/ssh.ts';
import type {
  StreamAdmission,
  StreamChunk,
  StreamEnd,
  StreamError,
  StreamHead,
} from '../../../contracts/src/protocol/stream.ts';
import type {
  CallerProcess,
  ServiceCall,
  ServiceOutcome,
} from '../../../contracts/src/service/contracts.ts';
import type { ServicePolicy } from '../../../contracts/src/service/policy-schema.ts';
import type { Audit } from '../broker/audit.ts';
import type { NodeConfig } from '../config/node.ts';
import type { ExecutionAdmission } from '../node/admission.ts';
import { openLaneStream } from '../node/lane-stream.ts';
import {
  type SshCallerCallbacks,
  SshCallerManager,
  type SshCallerOpenRequest,
  type SshCallerOpenResult,
} from '../node/ssh-caller.ts';
import type { SshTargetManager } from '../node/ssh-target.ts';
import type { StreamConsumer, StreamConsumerEvent } from '../node/stream-consumer.ts';
import { StreamProducerManager } from '../node/stream-producer.ts';
import type { ServiceExecutor } from '../service/executor.ts';
import { ServiceLane } from '../service/lane.ts';
import type { TraceService } from '../service/trace.ts';
import type { DirectConnection } from './connection.ts';
import { DIRECT_HIGH_PRIORITY_MAX_BYTES, type DirectFrame } from './framing.ts';
import { type DirectTargetSshMeta, dispatchDirectFrame } from './peer-inbound.ts';
import type { DirectFleetSyncBridge } from './peer-lane.ts';

export interface DirectSessionDeps {
  readonly conn: DirectConnection;
  readonly peerNodeId: NodeId;
  readonly auditLaneId: string;
  readonly getConfig: () => NodeConfig;
  readonly serviceExecutor: ServiceExecutor;
  readonly streamAdmission: ExecutionAdmission;
  readonly streamConsumerSlots: BoundedAdmission;
  readonly sshTargets: SshTargetManager;
  readonly fleet: DirectFleetSyncBridge;
  readonly audit?: Audit;
  readonly traceService?: TraceService;
  readonly onDirectRtt?: (peerId: NodeId, rttMs: number) => void;
  readonly onPeerFleetSerial: (serial: number | null) => void;
}

/**
 * Connection-scoped work container bound 1:1 to a single `DirectConnection`.
 *
 * Every unary call, producer stream, consumer stream, and SSH session launched on `conn` sends
 * strictly over `conn`, updates `conn`'s own watchdog from ground-truth active counts, and is torn
 * down cleanly the moment `conn` closes — whether `conn` is currently `primary` or `draining`.
 */
export class DirectSession {
  /** Unique lane identifier for `SshTargetManager` so two connections to the same peer never collide. */
  readonly sshLaneId: string;
  readonly conn: DirectConnection;
  private readonly serviceLane: ServiceLane;
  private readonly streamProducers: StreamProducerManager;
  private readonly streamConsumers = new Map<string, StreamConsumer>();
  private readonly pendingStreamOpens = new Map<
    string,
    (admission: StreamAdmission) => void
  >();
  private readonly sshCallers: SshCallerManager;
  private readonly pendingSshOpens = new Map<string, (admission: SshAdmission) => void>();
  private readonly targetSshMeta = new Map<string, DirectTargetSshMeta>();
  private activeCallerSsh = 0;
  private disposed = false;

  constructor(private readonly deps: DirectSessionDeps) {
    this.conn = deps.conn;
    this.sshLaneId = `${deps.auditLaneId}:${deps.conn.id}`;
    const config = deps.getConfig();
    const directTrace: TraceService | undefined =
      deps.traceService === undefined
        ? undefined
        : (call, phase, elapsedMs, outcome) =>
            deps.traceService?.(
              { ...call, lane: deps.auditLaneId },
              phase,
              elapsedMs,
              outcome,
            );

    this.serviceLane = new ServiceLane(
      config.nodeId,
      deps.serviceExecutor,
      {
        call: (route) => this.conn.send('service:call', route, 'high'),
        cancel: (id, to, origin) => {
          this.conn.send('service:cancel', { id, to, origin }, 'high');
        },
        result: (result) => {
          const payloadBytes =
            result.outcome.status === 'response' ? result.outcome.payload.length : 0;
          if (payloadBytes > DIRECT_HIGH_PRIORITY_MAX_BYTES) {
            void this.conn.sendBulk('service:result', result);
            return;
          }
          this.conn.send('service:result', result, 'high');
        },
      },
      directTrace,
      (target, rttMs) => deps.onDirectRtt?.(target, rttMs),
      deps.auditLaneId,
      () => this.notifyWatchdog(),
    );

    this.streamProducers = new StreamProducerManager(
      config,
      {
        head: async (head: StreamHead) => ({
          ok: await this.conn.sendBulk('stream:head', head),
          detail: 'direct lane send failed',
        }),
        chunk: async (chunk: StreamChunk) => ({
          ok: await this.conn.sendBulk('stream:chunk', chunk),
          detail: 'direct lane send failed',
        }),
        end: async (end: StreamEnd) => {
          this.deps.audit?.write({
            kind: 'stream-terminal',
            streamId: end.streamId,
            from: this.deps.peerNodeId,
            transport: 'direct',
            reason: 'end',
          });
          return {
            ok: await this.conn.sendBulk('stream:end', end),
            detail: 'direct lane send failed',
          };
        },
        error: async (error: StreamError) => {
          this.deps.audit?.write({
            kind: 'stream-terminal',
            streamId: error.streamId,
            from: this.deps.peerNodeId,
            transport: 'direct',
            reason: error.reason,
          });
          return {
            ok: await this.conn.sendBulk('stream:error', error),
            detail: 'direct lane send failed',
          };
        },
      },
      deps.streamAdmission,
      deps.serviceExecutor,
      () => this.notifyWatchdog(),
    );

    this.sshCallers = new SshCallerManager(config.nodeId);
  }

  /** Ground-truth count of active work owned by THIS connection (zero separate leak-prone counters). */
  hasActiveWork(): boolean {
    return (
      this.serviceLane.activeCount > 0 ||
      this.streamProducers.activeCount > 0 ||
      this.streamConsumers.size > 0 ||
      this.pendingStreamOpens.size > 0 ||
      this.activeCallerSsh > 0 ||
      this.pendingSshOpens.size > 0 ||
      this.deps.sshTargets.activeCountForLane(this.sshLaneId) > 0 ||
      this.conn.framed.hasPendingWrites
    );
  }

  invokeService(
    request: ServiceCall,
    signal?: AbortSignal,
    callerProcess?: CallerProcess,
    invocationId?: string,
  ): Promise<ServiceOutcome> {
    return this.serviceLane.call(request, signal, callerProcess, invocationId);
  }

  openStream(
    request: LocalStreamRequest,
    callerProcess?: CallerProcess,
  ): AsyncIterableIterator<StreamConsumerEvent> {
    const config = this.deps.getConfig();
    const iter = openLaneStream(
      {
        nodeId: config.nodeId,
        defaultTimeoutMs: config.defaultTimeoutMs,
        maxBufferedBytes: config.admission.maxStreamBufferedBytes,
      },
      this.streamConsumers,
      this.deps.streamConsumerSlots,
      {
        window: async (window) => ({
          ok: this.conn.send('stream:window', window, 'high'),
          detail: 'direct lane unavailable',
        }),
        cancel: async (cancel) => ({
          ok: this.conn.send('stream:cancel', cancel, 'high'),
          detail: 'direct lane unavailable',
        }),
        open: (open, acknowledge) => {
          this.pendingStreamOpens.set(open.streamId, acknowledge);
          this.notifyWatchdog();
          const sent = this.conn.send('stream:open', open, 'high');
          if (!sent) {
            this.pendingStreamOpens.delete(open.streamId);
            this.notifyWatchdog();
          }
          return sent;
        },
      },
      request,
      callerProcess,
      () => this.notifyWatchdog(),
    );
    this.notifyWatchdog();
    return iter;
  }

  openSsh(
    request: SshCallerOpenRequest,
    callbacks: SshCallerCallbacks,
  ): Promise<SshCallerOpenResult> {
    this.activeCallerSsh += 1;
    this.notifyWatchdog();
    const wrapped: SshCallerCallbacks = {
      onData: callbacks.onData,
      onDrain: callbacks.onDrain,
      onHalfClose: callbacks.onHalfClose,
      onClose: (reason, detail) => {
        this.activeCallerSsh = Math.max(0, this.activeCallerSsh - 1);
        this.notifyWatchdog();
        callbacks.onClose(reason, detail);
      },
    };
    return this.sshCallers
      .open(
        request,
        {
          open: (message, acknowledge) => {
            this.pendingSshOpens.set(message.sessionId, acknowledge);
            this.notifyWatchdog();
            const sent = this.conn.send('ssh:open', message, 'high');
            if (!sent) {
              this.pendingSshOpens.delete(message.sessionId);
              this.notifyWatchdog();
            }
            return sent;
          },
          data: (frame) => {
            this.conn.send('ssh:data', frame, 'high');
          },
          window: (frame) => {
            this.conn.send('ssh:window', frame, 'high');
          },
          halfClose: (frame) => {
            this.conn.send('ssh:half-close', frame, 'high');
          },
          close: (frame) => {
            this.conn.send('ssh:close', frame, 'high');
          },
        },
        wrapped,
        WIRE_PROTOCOL_VERSION,
        WIRE_PROTOCOL_CALLER_PROCESS_VERSION,
      )
      .then((result) => {
        if (!result.ok) {
          this.activeCallerSsh = Math.max(0, this.activeCallerSsh - 1);
          this.notifyWatchdog();
        }
        return result;
      });
  }

  revokeDisallowed(
    servicePolicy: ServicePolicy,
    nextSshCallers: readonly NodeId[],
  ): void {
    this.streamProducers.revokeDisallowed(servicePolicy);
    if (
      !nextSshCallers.includes(this.deps.peerNodeId) &&
      this.deps.sshTargets.activeCountForLane(this.sshLaneId) > 0
    ) {
      this.deps.sshTargets.revokeCallerOnLane(
        this.sshLaneId,
        this.deps.peerNodeId,
        `direct ssh grant for ${this.deps.peerNodeId} was revoked`,
      );
      this.targetSshMeta.clear();
      this.notifyWatchdog();
    }
  }

  handleFrame(frame: DirectFrame): void {
    if (this.disposed) return;
    dispatchDirectFrame(
      {
        sshLaneId: this.sshLaneId,
        peerNodeId: this.deps.peerNodeId,
        getConfig: this.deps.getConfig,
        serviceExecutor: this.deps.serviceExecutor,
        serviceLane: this.serviceLane,
        streamConsumers: this.streamConsumers,
        streamProducers: this.streamProducers,
        pendingStreamOpens: this.pendingStreamOpens,
        sshCallers: this.sshCallers,
        sshTargets: this.deps.sshTargets,
        pendingSshOpens: this.pendingSshOpens,
        targetSshMeta: this.targetSshMeta,
        fleet: this.deps.fleet,
        audit: this.deps.audit,
        onPeerFleetSerial: this.deps.onPeerFleetSerial,
        notifyWatchdog: () => this.notifyWatchdog(),
      },
      this.conn,
      frame,
    );
  }

  async stopProducers(): Promise<void> {
    await this.streamProducers.stop();
  }

  /** Terminates every call, stream and SSH session owned by THIS connection immediately. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.serviceLane.disconnect('lane-disconnect');

    const laneLost = (detail: string) =>
      transportFailure('lane-lost-after-dispatch', detail);
    for (const [streamId, ack] of [...this.pendingStreamOpens.entries()]) {
      this.pendingStreamOpens.delete(streamId);
      ack({
        accepted: false,
        ...laneLost('direct lane closed before stream admission'),
        limits: null,
      });
    }
    for (const consumer of [...this.streamConsumers.values()]) {
      consumer.abort({
        streamId: consumer.streamId,
        from: this.deps.peerNodeId,
        ...laneLost('direct lane closed'),
        reason: 'disconnect',
      });
    }
    this.streamConsumers.clear();

    for (const [sessionId, ack] of [...this.pendingSshOpens.entries()]) {
      this.pendingSshOpens.delete(sessionId);
      ack({
        accepted: false,
        ...laneLost('direct lane closed before ssh admission'),
        limits: null,
        targetInitialWindowBytes: null,
      });
    }
    this.sshCallers.disconnect();
    this.activeCallerSsh = 0;
    this.deps.sshTargets.disconnectLane(this.sshLaneId);
    this.targetSshMeta.clear();
    void this.streamProducers.stop();
  }

  private notifyWatchdog(): void {
    if (!this.disposed) this.conn.notifyActiveWorkChanged();
  }
}
