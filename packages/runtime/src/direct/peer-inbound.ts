import { z } from 'zod';
import { FleetBundleSchema } from '../../../contracts/src/fleet/bundle.ts';
import { FleetSerialSchema } from '../../../contracts/src/fleet/identity.ts';
import {
  DEFAULT_STREAM_SLOW_CONSUMER_TIMEOUT_MS,
  MAX_STREAM_CHUNK_BYTES,
  MAX_STREAM_WINDOW_BYTES,
} from '../../../contracts/src/protocol/bounds.ts';
import {
  NOT_REFUSED,
  policyRefusal,
  requestRefusal,
} from '../../../contracts/src/protocol/failure.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import {
  type SshAdmission,
  SshAdmissionSchema,
  SshCloseSchema,
  SshDataSchema,
  SshHalfCloseSchema,
  SshOpenSchema,
  SshWindowSchema,
} from '../../../contracts/src/protocol/ssh.ts';
import {
  type StreamAdmission,
  StreamAdmissionSchema,
  StreamCancelSchema,
  StreamChunkSchema,
  StreamEndSchema,
  StreamErrorSchema,
  type StreamLimits,
  type StreamOpen,
  StreamOpenSchema,
  StreamWindowSchema,
} from '../../../contracts/src/protocol/stream.ts';
import {
  type CallerProcess,
  ServiceCancelSchema,
  type ServiceResult,
  serviceFailure,
  WireServiceResultSchema,
  WireServiceRouteSchema,
} from '../../../contracts/src/service/contracts.ts';
import type { Audit } from '../broker/audit.ts';
import type { NodeConfig } from '../config/node.ts';
import { wireLogger } from '../logger.ts';
import type { SshCallerManager } from '../node/ssh-caller.ts';
import type { SshTargetManager } from '../node/ssh-target.ts';
import type { StreamConsumer } from '../node/stream-consumer.ts';
import type { StreamProducerManager } from '../node/stream-producer.ts';
import { callerProgramName } from '../service/audit-summary.ts';
import type { ServiceExecutor } from '../service/executor.ts';
import type { ServiceLane } from '../service/lane.ts';
import { isServiceStreamStillAuthorized } from '../service/policy.ts';
import type { DirectConnection } from './connection.ts';
import type { DirectFrame } from './framing.ts';
import {
  handleInboundDirectSshOpen,
  recordDirectSshCloseAudit,
} from './peer-inbound-ssh.ts';
import type { DirectFleetSyncBridge } from './peer-lane.ts';

const DirectFleetSerialSchema = z.strictObject({
  fleetSerial: FleetSerialSchema.nullable(),
});

export interface DirectTargetSshMeta {
  readonly startedAtMs: number;
  readonly callerProcess: CallerProcess | null;
}

export interface DirectInboundContext {
  readonly sshLaneId: string;
  readonly peerNodeId: NodeId;
  readonly getConfig: () => NodeConfig;
  readonly serviceExecutor: ServiceExecutor;
  readonly serviceLane: ServiceLane;
  readonly streamConsumers: Map<string, StreamConsumer>;
  readonly streamProducers: StreamProducerManager;
  readonly pendingStreamOpens: Map<string, (admission: StreamAdmission) => void>;
  readonly sshCallers: SshCallerManager;
  readonly sshTargets: SshTargetManager;
  readonly pendingSshOpens: Map<string, (admission: SshAdmission) => void>;
  readonly targetSshMeta: Map<string, DirectTargetSshMeta>;
  readonly fleet: DirectFleetSyncBridge;
  readonly audit?: Audit;
  readonly onPeerFleetSerial: (serial: number | null) => void;
  readonly notifyWatchdog: () => void;
}

/** Default total byte ceiling for direct service streams (1 GiB, matching the broker default). */
const DIRECT_STREAM_TOTAL_BYTES = 1024 * 1024 * 1024;

function defaultDirectStreamLimits(config: NodeConfig): StreamLimits {
  return {
    maxChunkBytes: MAX_STREAM_CHUNK_BYTES,
    maxWindowBytes: Math.min(
      MAX_STREAM_WINDOW_BYTES,
      config.admission.maxStreamBufferedBytes,
    ),
    maxStreamBytes: DIRECT_STREAM_TOTAL_BYTES,
    slowConsumerTimeoutMs: DEFAULT_STREAM_SLOW_CONSUMER_TIMEOUT_MS,
  };
}

function handleInboundStreamOpen(
  ctx: DirectInboundContext,
  conn: DirectConnection,
  open: StreamOpen,
): void {
  const config = ctx.getConfig();
  const peerId = ctx.peerNodeId;
  const callerProgram = callerProgramName(open.callerProcess);
  const subject =
    open.source.kind === 'service'
      ? `${open.source.service}.${open.source.operation}`
      : open.source.profile;

  const reply = (admission: StreamAdmission): void => {
    ctx.audit?.write({
      kind: 'stream-open',
      streamId: open.streamId,
      from: peerId,
      to: config.nodeId,
      ...(callerProgram === undefined ? {} : { callerProgram }),
      transport: 'direct',
      source: open.source.kind,
      subject,
      requestBytes:
        open.source.kind === 'service'
          ? Buffer.byteLength(open.source.payload, 'utf8')
          : 0,
      resumeRequested: open.source.kind === 'profile' && open.source.cursor !== null,
      accepted: admission.accepted,
      transportCause: admission.transportCause,
      refusal: admission.refusal,
      detail: admission.detail,
    });
    conn.send('stream:open-ack', { streamId: open.streamId, admission }, 'high');
  };

  if (open.from !== peerId || open.to !== config.nodeId) {
    reply({
      accepted: false,
      ...requestRefusal(
        'direct stream envelope does not match authenticated peer',
        'rejected',
      ),
      limits: null,
    });
    return;
  }
  if (open.device === true || open.devicePermissions !== undefined) {
    reply({
      accepted: false,
      ...policyRefusal('paired device streams are not permitted on direct peer lanes'),
      limits: null,
    });
    return;
  }
  if (open.source.kind !== 'service') {
    reply({
      accepted: false,
      ...policyRefusal('profile streams are broker-only and not served on direct lanes'),
      limits: null,
    });
    return;
  }
  if (
    !config.serves ||
    !isServiceStreamStillAuthorized(ctx.serviceExecutor.currentPolicy(), config.nodeId, {
      from: peerId,
      to: config.nodeId,
      source: open.source,
    })
  ) {
    reply({
      accepted: false,
      ...policyRefusal(
        `direct service stream policy does not allow ${peerId} -> ${config.nodeId} ${subject}`,
      ),
      limits: null,
    });
    return;
  }
  const limits = defaultDirectStreamLimits(config);
  reply({ accepted: true, ...NOT_REFUSED, limits });
  ctx.streamProducers.start({ open, limits });
}

/** Routes validated inbound frames from one authenticated direct mTLS connection to its session. */
export function dispatchDirectFrame(
  ctx: DirectInboundContext,
  conn: DirectConnection,
  frame: DirectFrame,
): void {
  const localNodeId = ctx.getConfig().nodeId;
  const peerId = ctx.peerNodeId;
  switch (frame.event) {
    case 'fleet:bundle': {
      const parsed = FleetBundleSchema.safeParse(frame.payload);
      if (parsed.success) {
        ctx.onPeerFleetSerial(parsed.data.serial);
        const adopted = ctx.fleet.adoptPeerBundle(parsed.data, peerId);
        if (adopted) {
          conn.send(
            'direct:fleet-serial',
            { fleetSerial: ctx.fleet.currentSerial() },
            'high',
          );
        }
      }
      break;
    }
    case 'direct:fleet-serial': {
      const parsed = DirectFleetSerialSchema.safeParse(frame.payload);
      if (parsed.success) ctx.onPeerFleetSerial(parsed.data.fleetSerial);
      break;
    }
    case 'service:call': {
      const parsed = WireServiceRouteSchema.safeParse(frame.payload);
      if (!parsed.success) return;
      if (parsed.data.from !== peerId || parsed.data.to !== localNodeId) {
        conn.send(
          'service:result',
          {
            id: parsed.data.id,
            from: localNodeId,
            outcome: serviceFailure(
              'denied',
              'not-dispatched',
              null,
              'policy',
              `direct service envelope mismatch (${parsed.data.from} -> ${parsed.data.to})`,
            ),
          } satisfies ServiceResult,
          'high',
        );
        return;
      }
      if (parsed.data.device === true || parsed.data.devicePermissions !== undefined) {
        conn.send(
          'service:result',
          {
            id: parsed.data.id,
            from: localNodeId,
            outcome: serviceFailure(
              'denied',
              'not-dispatched',
              null,
              'policy',
              'paired device calls are not permitted on direct peer lanes',
            ),
          } satisfies ServiceResult,
          'high',
        );
        return;
      }
      ctx.serviceLane.invoke(parsed.data);
      break;
    }
    case 'service:result': {
      const parsed = WireServiceResultSchema.safeParse(frame.payload);
      if (parsed.success && parsed.data.from === peerId)
        ctx.serviceLane.result(parsed.data);
      break;
    }
    case 'service:cancel': {
      const parsed = ServiceCancelSchema.safeParse(frame.payload);
      if (parsed.success) ctx.serviceLane.cancel(parsed.data.id, parsed.data.origin);
      break;
    }
    case 'stream:open': {
      const parsed = StreamOpenSchema.safeParse(frame.payload);
      if (parsed.success) handleInboundStreamOpen(ctx, conn, parsed.data);
      break;
    }
    case 'stream:open-ack': {
      const ackWrap = frame.payload;
      if (
        typeof ackWrap !== 'object' ||
        ackWrap === null ||
        !('streamId' in ackWrap) ||
        typeof ackWrap.streamId !== 'string' ||
        !('admission' in ackWrap)
      ) {
        return;
      }
      const parsed = StreamAdmissionSchema.safeParse(ackWrap.admission);
      if (!parsed.success) return;
      const ack = ctx.pendingStreamOpens.get(ackWrap.streamId);
      if (ack !== undefined) {
        ctx.pendingStreamOpens.delete(ackWrap.streamId);
        ack(parsed.data);
        ctx.notifyWatchdog();
      }
      break;
    }
    case 'stream:chunk': {
      const parsed = StreamChunkSchema.safeParse(frame.payload);
      if (parsed.success)
        ctx.streamConsumers.get(parsed.data.streamId)?.pushChunk(parsed.data);
      break;
    }
    case 'stream:window': {
      const parsed = StreamWindowSchema.safeParse(frame.payload);
      if (parsed.success)
        ctx.streamProducers.addCredit(parsed.data.streamId, parsed.data.creditBytes);
      break;
    }
    case 'stream:cancel': {
      const parsed = StreamCancelSchema.safeParse(frame.payload);
      if (parsed.success) ctx.streamProducers.cancel(parsed.data);
      break;
    }
    case 'stream:end': {
      const parsed = StreamEndSchema.safeParse(frame.payload);
      if (parsed.success) {
        ctx.streamConsumers.get(parsed.data.streamId)?.pushEnd(parsed.data);
        ctx.notifyWatchdog();
      }
      break;
    }
    case 'stream:error': {
      const parsed = StreamErrorSchema.safeParse(frame.payload);
      if (parsed.success) {
        ctx.streamConsumers.get(parsed.data.streamId)?.pushFailure(parsed.data);
        ctx.notifyWatchdog();
      }
      break;
    }
    case 'ssh:open': {
      const parsed = SshOpenSchema.safeParse(frame.payload);
      if (parsed.success) handleInboundDirectSshOpen(ctx, conn, parsed.data);
      break;
    }
    case 'ssh:open-ack': {
      const ackWrap = frame.payload;
      if (
        typeof ackWrap !== 'object' ||
        ackWrap === null ||
        !('sessionId' in ackWrap) ||
        typeof ackWrap.sessionId !== 'string' ||
        !('admission' in ackWrap)
      ) {
        return;
      }
      const parsed = SshAdmissionSchema.safeParse(ackWrap.admission);
      if (!parsed.success) return;
      const ack = ctx.pendingSshOpens.get(ackWrap.sessionId);
      if (ack !== undefined) {
        ctx.pendingSshOpens.delete(ackWrap.sessionId);
        ack(parsed.data);
        ctx.notifyWatchdog();
      }
      break;
    }
    case 'ssh:data': {
      const parsed = SshDataSchema.safeParse(frame.payload);
      if (!parsed.success) return;
      if (!ctx.sshCallers.data(parsed.data))
        ctx.sshTargets.data(ctx.sshLaneId, parsed.data);
      break;
    }
    case 'ssh:window': {
      const parsed = SshWindowSchema.safeParse(frame.payload);
      if (!parsed.success) return;
      if (!ctx.sshCallers.window(parsed.data))
        ctx.sshTargets.window(ctx.sshLaneId, parsed.data);
      break;
    }
    case 'ssh:half-close': {
      const parsed = SshHalfCloseSchema.safeParse(frame.payload);
      if (!parsed.success) return;
      if (!ctx.sshCallers.halfClose(parsed.data))
        ctx.sshTargets.halfClose(ctx.sshLaneId, parsed.data);
      break;
    }
    case 'ssh:close': {
      const parsed = SshCloseSchema.safeParse(frame.payload);
      if (!parsed.success) return;
      if (!ctx.sshCallers.close(parsed.data)) {
        const stats = ctx.sshTargets.sessionStats(parsed.data.sessionId);
        recordDirectSshCloseAudit(ctx, parsed.data.sessionId, parsed.data, stats);
        ctx.sshTargets.close(ctx.sshLaneId, parsed.data);
      }
      ctx.notifyWatchdog();
      break;
    }
    default:
      wireLogger.warn('[wire:direct] ignored unknown direct frame', {
        peer: peerId,
        event: frame.event,
      });
  }
}
