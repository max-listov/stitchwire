import {
  capacityRefusal,
  NOT_REFUSED,
  policyRefusal,
  type Refused,
  requestRefusal,
} from '../../../contracts/src/protocol/failure.ts';
import {
  SSH_DEFAULT_CHUNK_BYTES,
  SSH_DEFAULT_MAX_SESSIONS_PER_PAIR,
  SSH_DEFAULT_SLOW_CONSUMER_TIMEOUT_MS,
  SSH_DEFAULT_WINDOW_BYTES,
  type SshAdmission,
  type SshClose,
  type SshData,
  type SshHalfClose,
  type SshLimits,
  type SshOpen,
  type SshWindow,
} from '../../../contracts/src/protocol/ssh.ts';
import type { SshCloseStats } from '../node/ssh-target.ts';
import type { DirectConnection } from './connection.ts';
import type { DirectInboundContext } from './peer-inbound.ts';

/** Writes the target-side `ssh-close` audit record with real byte counts from `SshTargetManager`. */
export function recordDirectSshCloseAudit(
  ctx: DirectInboundContext,
  sessionId: string,
  frame: SshClose,
  stats: SshCloseStats | undefined,
): void {
  const meta = ctx.targetSshMeta.get(sessionId);
  if (meta === undefined) return;
  ctx.targetSshMeta.delete(sessionId);
  ctx.audit?.write({
    kind: 'ssh-close',
    sessionId,
    from: ctx.peerNodeId,
    to: ctx.getConfig().nodeId,
    callerProcess: meta.callerProcess,
    transport: 'direct',
    durationMs: Math.max(0, performance.now() - meta.startedAtMs),
    callerToTargetBytes: stats?.callerToTargetBytes ?? 0,
    targetToCallerBytes: stats?.targetToCallerBytes ?? 0,
    reason: frame.reason,
    detail: frame.detail ?? '',
  });
}

/** Validates and admits an inbound `ssh:open` frame over a direct mTLS peer connection. */
export function handleInboundDirectSshOpen(
  ctx: DirectInboundContext,
  conn: DirectConnection,
  request: SshOpen,
): void {
  const config = ctx.getConfig();
  const peerId = ctx.peerNodeId;

  const refuse = (refused: Refused): void => {
    ctx.audit?.write({
      kind: 'ssh-open',
      sessionId: request.sessionId,
      from: peerId,
      to: config.nodeId,
      callerProcess: request.callerProcess ?? null,
      transport: 'direct',
      accepted: false,
      transportCause: refused.transportCause,
      refusal: refused.refusal,
      detail: refused.detail,
    });
    conn.send(
      'ssh:open-ack',
      {
        sessionId: request.sessionId,
        admission: {
          accepted: false,
          ...refused,
          limits: null,
          targetInitialWindowBytes: null,
        } satisfies SshAdmission,
      },
      'high',
    );
  };

  if (request.from !== peerId || request.to !== config.nodeId) {
    refuse(
      requestRefusal('direct ssh envelope does not match authenticated peer', 'rejected'),
    );
    return;
  }
  if (!config.direct.sshCallers.includes(peerId)) {
    refuse(
      policyRefusal(
        `fleet ssh policy does not allow direct ${peerId} -> ${config.nodeId}`,
      ),
    );
    return;
  }
  if (
    ctx.sshTargets.activeCountForLane(ctx.sshLaneId) >= SSH_DEFAULT_MAX_SESSIONS_PER_PAIR
  ) {
    refuse(
      capacityRefusal(
        `direct ssh per-pair session limit (${SSH_DEFAULT_MAX_SESSIONS_PER_PAIR}) reached`,
      ),
    );
    return;
  }

  const limits: SshLimits = {
    chunkBytes: SSH_DEFAULT_CHUNK_BYTES,
    windowBytes: SSH_DEFAULT_WINDOW_BYTES,
    maxLifetimeMs: Math.min(
      config.ssh.maxLifetimeMs,
      request.maxLifetimeMs ?? config.ssh.maxLifetimeMs,
    ),
    idleTimeoutMs: config.ssh.idleTimeoutMs,
    slowConsumerTimeoutMs: SSH_DEFAULT_SLOW_CONSUMER_TIMEOUT_MS,
  };
  ctx.targetSshMeta.set(request.sessionId, {
    startedAtMs: performance.now(),
    callerProcess: request.callerProcess ?? null,
  });
  ctx.notifyWatchdog();

  ctx.sshTargets.accept(
    ctx.sshLaneId,
    { open: request, limits },
    {
      data: (frame: SshData) => {
        conn.send('ssh:data', frame, 'high');
      },
      window: (frame: SshWindow) => {
        conn.send('ssh:window', frame, 'high');
      },
      halfClose: (frame: SshHalfClose) => {
        conn.send('ssh:half-close', frame, 'high');
      },
      close: (frame: SshClose, stats?: SshCloseStats) => {
        recordDirectSshCloseAudit(ctx, request.sessionId, frame, stats);
        ctx.notifyWatchdog();
        conn.send('ssh:close', frame, 'high');
      },
    },
    (ack) => {
      if (!ack.accepted) {
        ctx.targetSshMeta.delete(request.sessionId);
        ctx.notifyWatchdog();
        refuse({
          failure: ack.failure,
          refusal: ack.refusal,
          retryAfterMs: ack.retryAfterMs,
          transportCause: ack.transportCause,
          detail: ack.detail,
        });
        return;
      }
      ctx.audit?.write({
        kind: 'ssh-open',
        sessionId: request.sessionId,
        from: peerId,
        to: config.nodeId,
        callerProcess: request.callerProcess ?? null,
        transport: 'direct',
        accepted: true,
        transportCause: null,
        refusal: 'none',
        detail: '',
      });
      conn.send(
        'ssh:open-ack',
        {
          sessionId: request.sessionId,
          admission: {
            accepted: true,
            ...NOT_REFUSED,
            limits,
            targetInitialWindowBytes: ack.initialWindowBytes,
          } satisfies SshAdmission,
        },
        'high',
      );
    },
  );
}
