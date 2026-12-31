import type { Duplex } from 'node:stream';
import type { NodeUpgrade, NodeUpgradeHandler } from 'stitchkit/node';
import type { Refused } from '../../../contracts/src/protocol/failure.ts';
import { NodeIdSchema } from '../../../contracts/src/protocol/identity.ts';
import {
  SSH_MAX_LIFETIME_MS,
  type SshCloseReason,
} from '../../../contracts/src/protocol/ssh.ts';
import {
  type CallerProcess,
  CallerProcessSchema,
} from '../../../contracts/src/service/contracts.ts';
import type { Agent } from './agent-contract.ts';
import type { SshCallerSession } from './ssh-caller.ts';
import {
  encodeSshDoorFrame,
  SSH_DOOR_FRAME_CLOSE,
  SSH_DOOR_FRAME_DATA,
  SSH_DOOR_FRAME_HALF_CLOSE,
  SSH_DOOR_UPGRADE_PATH,
  SSH_DOOR_UPGRADE_PROTOCOL,
  SshDoorFrameDecoder,
} from './ssh-door-framing.ts';

function statusForRefusal(refused: Refused): { code: number; text: string } {
  if (refused.failure === 'denied' || refused.refusal === 'policy') {
    return { code: 403, text: 'Forbidden' };
  }
  if (refused.failure === 'timeout') {
    return { code: 504, text: 'Gateway Timeout' };
  }
  if (refused.failure === 'rejected' || refused.refusal === 'request') {
    return { code: 400, text: 'Bad Request' };
  }
  return { code: 503, text: 'Service Unavailable' };
}

function safeWrite(socket: Duplex, chunk: string | Uint8Array): boolean {
  if (socket.destroyed || socket.writableEnded) return false;
  try {
    return socket.write(chunk);
  } catch {
    return false;
  }
}

function writeHttpError(socket: Duplex, code: number, text: string, body: unknown): void {
  if (socket.destroyed || socket.writableEnded) return;
  const payload = `${JSON.stringify(body)}\n`;
  const response = `HTTP/1.1 ${code} ${text}\r\nContent-Type: application/json\r\nContent-Length: ${Buffer.byteLength(payload)}\r\nConnection: close\r\n\r\n${payload}`;
  try {
    socket.end(response, () => {
      if (!socket.destroyed) socket.destroy();
    });
  } catch {
    // Peer already closed; permanent error listener handles cleanup without crashing agent.
    if (!socket.destroyed) socket.destroy();
  }
}

function toCallerProcess(peer: NodeUpgrade['peer']): CallerProcess | undefined {
  if (peer === undefined) return undefined;
  const parsed = CallerProcessSchema.safeParse({
    pid: peer.pid,
    uid: peer.uid,
    pidVersion: peer.pidVersion,
    executable: peer.executable,
    name: peer.name,
  });
  return parsed.success ? parsed.data : undefined;
}

function parseOptionalInt(
  raw: string | null,
  min: number,
  max: number,
  name: string,
): { ok: true; value: number | undefined } | { ok: false; detail: string } {
  if (raw === null) return { ok: true, value: undefined };
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < min || parsed > max) {
    return { ok: false, detail: `${name} must be an integer between ${min} and ${max}` };
  }
  return { ok: true, value: parsed };
}

type PreUpgradeEvent =
  | { readonly kind: 'data'; readonly chunk: Uint8Array }
  | { readonly kind: 'half-close' }
  | { readonly kind: 'close'; readonly reason: SshCloseReason; readonly detail: string };

async function handleUpgrade(node: Agent, upgradeInfo: NodeUpgrade): Promise<void> {
  const { request: req, socket, peer } = upgradeInfo;
  // Attach permanent error and close listeners on the very first line before any write or await
  // so a vanished proxy client (`EPIPE` / `ECONNRESET`) can never become an uncaught socket error
  // that crashes the agent process and every service running on this machine.
  let socketClosed = false;
  let activeSession: SshCallerSession | null = null;
  socket.on('error', () => {
    socketClosed = true;
    activeSession?.close('caller-closed', 'local ssh-proxy socket error');
  });
  socket.on('close', () => {
    socketClosed = true;
    activeSession?.close('caller-closed', 'local ssh-proxy socket closed');
  });

  const upgrade = req.headers.upgrade;
  if (
    typeof upgrade !== 'string' ||
    upgrade.toLowerCase() !== SSH_DOOR_UPGRADE_PROTOCOL
  ) {
    writeHttpError(socket, 400, 'Bad Request', {
      failure: 'rejected',
      detail: `unsupported upgrade protocol; expected ${SSH_DOOR_UPGRADE_PROTOCOL}`,
    });
    return;
  }

  let url: URL;
  try {
    url = new URL(req.url ?? '/', 'http://localhost');
  } catch {
    writeHttpError(socket, 400, 'Bad Request', {
      failure: 'rejected',
      detail: 'invalid upgrade request URL',
    });
    return;
  }
  if (url.pathname !== SSH_DOOR_UPGRADE_PATH) {
    writeHttpError(socket, 404, 'Not Found', {
      failure: 'rejected',
      detail: `unknown upgrade path ${url.pathname}`,
    });
    return;
  }

  const parsedTarget = NodeIdSchema.safeParse(url.searchParams.get('to'));
  if (!parsedTarget.success) {
    writeHttpError(socket, 400, 'Bad Request', {
      failure: 'rejected',
      detail: 'missing or invalid target node id in ?to=',
    });
    return;
  }

  const timeoutParam = parseOptionalInt(
    url.searchParams.get('timeoutMs'),
    1_000,
    300_000,
    'timeoutMs',
  );
  if (!timeoutParam.ok) {
    writeHttpError(socket, 400, 'Bad Request', {
      failure: 'rejected',
      detail: timeoutParam.detail,
    });
    return;
  }

  const lifetimeParam = parseOptionalInt(
    url.searchParams.get('maxLifetimeMs'),
    1_000,
    SSH_MAX_LIFETIME_MS,
    'maxLifetimeMs',
  );
  if (!lifetimeParam.ok) {
    writeHttpError(socket, 400, 'Bad Request', {
      failure: 'rejected',
      detail: lifetimeParam.detail,
    });
    return;
  }

  let upgraded = false;
  let pendingBackpressuredBytes = 0;
  // Buffer any early remote `ssh:data` / `ssh:half-close` / `ssh:close` events arriving before
  // `HTTP/1.1 101 Switching Protocols` is written and `activeSession` is bound.
  const preUpgradeEvents: PreUpgradeEvent[] = [];

  const deliverData = (chunk: Uint8Array): void => {
    if (socketClosed || socket.destroyed || socket.writableEnded) return;
    const ok = safeWrite(socket, encodeSshDoorFrame(SSH_DOOR_FRAME_DATA, chunk));
    if (ok) {
      activeSession?.replenish(chunk.byteLength);
    } else if (!socketClosed && !socket.destroyed) {
      pendingBackpressuredBytes += chunk.byteLength;
    }
  };

  const deliverHalfClose = (): void => {
    if (socketClosed || socket.destroyed || socket.writableEnded) return;
    safeWrite(socket, encodeSshDoorFrame(SSH_DOOR_FRAME_HALF_CLOSE));
  };

  const endSocketWithCloseFrame = (reason: SshCloseReason, detail: string): void => {
    if (socketClosed || socket.destroyed || socket.writableEnded) return;
    socketClosed = true;
    const payload = Buffer.from(JSON.stringify({ reason, detail }), 'utf8');
    safeWrite(socket, encodeSshDoorFrame(SSH_DOOR_FRAME_CLOSE, payload));
    if (!socket.destroyed && !socket.writableEnded) {
      try {
        socket.end();
      } catch {
        // Ignored; permanent error listener covers abrupt peer disconnect.
      }
    }
  };

  const callerProcess = toCallerProcess(peer);
  const opened = await node.openSsh(
    {
      to: parsedTarget.data,
      ...(callerProcess === undefined ? {} : { callerProcess }),
      ...(timeoutParam.value === undefined ? {} : { timeoutMs: timeoutParam.value }),
      ...(lifetimeParam.value === undefined
        ? {}
        : { maxLifetimeMs: lifetimeParam.value }),
    },
    {
      onData: (chunk) => {
        if (!upgraded) {
          preUpgradeEvents.push({ kind: 'data', chunk: new Uint8Array(chunk) });
          return;
        }
        deliverData(chunk);
      },
      onDrain: () => {
        if (upgraded && !socketClosed && !socket.destroyed) socket.resume();
      },
      onHalfClose: () => {
        if (!upgraded) {
          preUpgradeEvents.push({ kind: 'half-close' });
          return;
        }
        deliverHalfClose();
      },
      onClose: (reason, detail) => {
        if (!upgraded) {
          preUpgradeEvents.push({ kind: 'close', reason, detail });
          return;
        }
        endSocketWithCloseFrame(reason, detail);
      },
    },
  );

  if (!opened.ok) {
    const status = statusForRefusal(opened.refused);
    writeHttpError(socket, status.code, status.text, opened.refused);
    return;
  }

  activeSession = opened.session;
  if (socketClosed || socket.destroyed || socket.writableEnded) {
    activeSession.close('caller-closed', 'local proxy disconnected before 101 upgrade');
    return;
  }

  safeWrite(
    socket,
    `HTTP/1.1 101 Switching Protocols\r\nUpgrade: ${SSH_DOOR_UPGRADE_PROTOCOL}\r\nConnection: Upgrade\r\n\r\n`,
  );
  upgraded = true;

  const decoder = new SshDoorFrameDecoder();
  const processChunk = (chunk: Uint8Array): void => {
    if (socketClosed || activeSession === null) return;
    let frames: ReturnType<SshDoorFrameDecoder['push']>;
    try {
      frames = decoder.push(chunk);
    } catch (error) {
      activeSession.close(
        'protocol-error',
        error instanceof Error ? error.message : String(error),
      );
      return;
    }
    for (const frame of frames) {
      if (frame.type === SSH_DOOR_FRAME_DATA) {
        const canContinue = activeSession.send(frame.payload);
        if (!canContinue) socket.pause();
      } else if (frame.type === SSH_DOOR_FRAME_HALF_CLOSE) {
        activeSession.halfClose();
      } else if (frame.type === SSH_DOOR_FRAME_CLOSE) {
        activeSession.close('caller-closed', 'local ssh-proxy requested close');
        return;
      }
    }
  };

  socket.on('drain', () => {
    if (pendingBackpressuredBytes > 0 && activeSession !== null) {
      const bytes = pendingBackpressuredBytes;
      pendingBackpressuredBytes = 0;
      activeSession.replenish(bytes);
    }
  });
  // `serveNode({ onUpgrade })` unshifts any initial bytes back into `socket`, so attaching
  // the `data` listener after `101` delivers both pipelined and subsequent frames in order.
  socket.on('data', (chunk: Buffer) => processChunk(chunk));

  // Replay any remote frames that arrived before `101` was flushed to the socket.
  for (const queued of preUpgradeEvents) {
    if (queued.kind === 'data') {
      deliverData(queued.chunk);
    } else if (queued.kind === 'half-close') {
      deliverHalfClose();
    } else {
      endSocketWithCloseFrame(queued.reason, queued.detail);
      return;
    }
  }
  preUpgradeEvents.length = 0;
}

/**
 * Returns the `serveNode({ unix, onUpgrade })` handler for `stitchwire ssh-proxy` connections,
 * forwarding the kernel-observed `peer` as `callerProcess` in `ssh:open`.
 */
export function createSshDoorUpgradeHandler(node: Agent): NodeUpgradeHandler {
  return async (upgrade) => {
    try {
      await handleUpgrade(node, upgrade);
    } catch (error: unknown) {
      writeHttpError(upgrade.socket, 500, 'Internal Server Error', {
        failure: 'transport',
        detail: error instanceof Error ? error.message : String(error),
      });
    }
  };
}
