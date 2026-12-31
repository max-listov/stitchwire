import { existsSync } from 'node:fs';
import { createConnection } from 'node:net';
import { z } from 'zod';
import { NodeIdSchema } from '../../../../contracts/src/protocol/identity.ts';
import { UnixSocketPathSchema } from '../../../../contracts/src/protocol/paths.ts';
import {
  SSH_MAX_CHUNK_BYTES,
  SSH_MAX_LIFETIME_MS,
} from '../../../../contracts/src/protocol/ssh.ts';
import { loadNodeConfig } from '../../config/io.ts';
import {
  encodeSshDoorFrame,
  SSH_DOOR_FRAME_CLOSE,
  SSH_DOOR_FRAME_DATA,
  SSH_DOOR_FRAME_HALF_CLOSE,
  SSH_DOOR_UPGRADE_PATH,
  SSH_DOOR_UPGRADE_PROTOCOL,
  SshDoorFrameDecoder,
} from '../../node/ssh-door-framing.ts';
import { flagValue, positional } from '../configuration.ts';
import { agentSocketPath } from '../door.ts';
import { fail } from '../io.ts';

const SSH_PROXY_USAGE =
  'usage: stitchwire ssh-proxy <node> [--timeout <ms>] [--max-lifetime <ms>] [--config <node.json>] [--socket <agent.sock>]';

const CloseFramePayloadSchema = z.object({
  reason: z.string().optional(),
  detail: z.string().optional(),
});

const HttpErrorPayloadSchema = z.object({
  failure: z.string().optional(),
  refusal: z.string().optional(),
  detail: z.string().optional(),
});

function resolveProxySocket(
  socketFlag: string | undefined,
  configFlag: string | undefined,
): string {
  if (socketFlag !== undefined) {
    const parsed = UnixSocketPathSchema.safeParse(socketFlag);
    if (!parsed.success) fail(`invalid --socket path: ${socketFlag}`);
    return parsed.data;
  }
  if (configFlag !== undefined) {
    return loadNodeConfig(configFlag).agentSocket;
  }
  try {
    return agentSocketPath();
  } catch (error) {
    fail(error instanceof Error ? error.message : String(error));
  }
}

function parsePositiveInt(
  raw: string | undefined,
  min: number,
  max: number,
  flagName: string,
): number | undefined {
  if (raw === undefined) return undefined;
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < min || parsed > max) {
    fail(`${flagName} expects an integer between ${min} and ${max}`);
  }
  return parsed;
}

/**
 * `stitchwire ssh-proxy <node>` — OpenSSH `ProxyCommand` stdio bridge over the local agent's
 * Unix door (`HTTP/1.1 Upgrade: stitchwire-ssh-v1`).
 *
 * `stdout` is strictly reserved for raw SSH protocol bytes; all diagnostics and refusals go to
 * `stderr` with a non-zero exit code.
 */
export async function runSshProxy(argv: string[]): Promise<number> {
  const rest = argv.slice(1);
  const targetArg = positional(rest)[0];
  if (targetArg === undefined) fail(SSH_PROXY_USAGE);
  const parsedTarget = NodeIdSchema.safeParse(targetArg);
  if (!parsedTarget.success) fail(`invalid target node id '${targetArg}'`);

  const timeoutMs = parsePositiveInt(
    flagValue(rest, '--timeout'),
    1_000,
    300_000,
    '--timeout',
  );
  const maxLifetimeMs = parsePositiveInt(
    flagValue(rest, '--max-lifetime'),
    1_000,
    SSH_MAX_LIFETIME_MS,
    '--max-lifetime',
  );
  const socketPath = resolveProxySocket(
    flagValue(rest, '--socket'),
    flagValue(rest, '--config'),
  );
  if (!existsSync(socketPath)) {
    fail(
      `no agent socket at ${socketPath} — is 'stitchwire agent' running on this machine?`,
    );
  }

  const query = new URLSearchParams({ to: parsedTarget.data });
  if (timeoutMs !== undefined) query.set('timeoutMs', String(timeoutMs));
  if (maxLifetimeMs !== undefined) query.set('maxLifetimeMs', String(maxLifetimeMs));

  return new Promise<number>((resolveExit) => {
    const socket = createConnection(socketPath);
    let settled = false;
    let upgraded = false;
    let headerBuffer: Buffer<ArrayBufferLike> = Buffer.alloc(0);
    let localHalfClosed = false;
    let remoteHalfClosed = false;
    const decoder = new SshDoorFrameDecoder();

    const finish = (code: number, stderrMessage?: string): void => {
      if (settled) return;
      settled = true;
      process.off('SIGINT', onSignal);
      process.off('SIGTERM', onSignal);
      process.stdin.off('data', onStdinData);
      process.stdin.off('end', onStdinEnd);
      process.stdin.off('error', onStdinError);
      process.stdout.off('drain', onStdoutDrain);
      process.stdin.pause();
      if (!socket.destroyed) socket.destroy();
      if (stderrMessage !== undefined && stderrMessage !== '') {
        console.error(`stitchwire ssh-proxy: ${stderrMessage}`);
      }
      resolveExit(code);
    };

    const onSignal = (): void => {
      if (upgraded && !socket.destroyed) {
        socket.write(encodeSshDoorFrame(SSH_DOOR_FRAME_CLOSE));
      }
      finish(130);
    };

    const onStdinData = (chunk: Buffer | string): void => {
      if (settled || !upgraded || localHalfClosed) return;
      const bytes = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
      let canContinue = true;
      for (let offset = 0; offset < bytes.byteLength; offset += SSH_MAX_CHUNK_BYTES) {
        const slice = bytes.subarray(
          offset,
          Math.min(bytes.byteLength, offset + SSH_MAX_CHUNK_BYTES),
        );
        if (!socket.write(encodeSshDoorFrame(SSH_DOOR_FRAME_DATA, slice))) {
          canContinue = false;
        }
      }
      if (!canContinue) process.stdin.pause();
    };

    const onStdinEnd = (): void => {
      if (settled || !upgraded || localHalfClosed) return;
      localHalfClosed = true;
      if (!socket.destroyed) {
        socket.write(encodeSshDoorFrame(SSH_DOOR_FRAME_HALF_CLOSE));
      }
      if (remoteHalfClosed) finish(0);
    };

    const onStdinError = (): void => {
      onStdinEnd();
    };

    const onStdoutDrain = (): void => {
      if (!settled && !socket.destroyed) socket.resume();
    };

    const handleFramedBytes = (bytes: Uint8Array): void => {
      if (settled || bytes.byteLength === 0) return;
      let frames: ReturnType<SshDoorFrameDecoder['push']>;
      try {
        frames = decoder.push(bytes);
      } catch (error) {
        finish(1, error instanceof Error ? error.message : String(error));
        return;
      }
      for (const frame of frames) {
        if (frame.type === SSH_DOOR_FRAME_DATA) {
          const ok = process.stdout.write(frame.payload);
          if (!ok) socket.pause();
        } else if (frame.type === SSH_DOOR_FRAME_HALF_CLOSE) {
          remoteHalfClosed = true;
          process.stdout.end();
          if (localHalfClosed) {
            finish(0);
            return;
          }
        } else if (frame.type === SSH_DOOR_FRAME_CLOSE) {
          let reason = 'closed';
          let detail = '';
          if (frame.payload.byteLength > 0) {
            try {
              const parsed = CloseFramePayloadSchema.safeParse(
                JSON.parse(Buffer.from(frame.payload).toString('utf8')),
              );
              if (parsed.success) {
                reason = parsed.data.reason ?? reason;
                detail = parsed.data.detail ?? '';
              }
            } catch {
              detail = Buffer.from(frame.payload).toString('utf8');
            }
          }
          if (reason === 'completed') {
            process.stdout.end();
            finish(0);
          } else {
            finish(
              1,
              detail === '' ? `session closed (${reason})` : `${reason}: ${detail}`,
            );
          }
          return;
        }
      }
    };

    process.on('SIGINT', onSignal);
    process.on('SIGTERM', onSignal);
    process.stdout.on('drain', onStdoutDrain);

    socket.on('drain', () => {
      if (!settled && upgraded && !localHalfClosed) process.stdin.resume();
    });

    socket.once('connect', () => {
      socket.write(
        `GET ${SSH_DOOR_UPGRADE_PATH}?${query.toString()} HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: ${SSH_DOOR_UPGRADE_PROTOCOL}\r\n\r\n`,
      );
    });

    socket.on('data', (chunk: Buffer) => {
      if (settled) return;
      if (upgraded) {
        handleFramedBytes(chunk);
        return;
      }
      headerBuffer =
        headerBuffer.byteLength === 0 ? chunk : Buffer.concat([headerBuffer, chunk]);
      const headerEnd = headerBuffer.indexOf('\r\n\r\n');
      if (headerEnd < 0) {
        if (headerBuffer.byteLength > 16_384) {
          finish(1, 'local agent returned an oversized upgrade header');
        }
        return;
      }

      const headerText = headerBuffer.subarray(0, headerEnd).toString('utf8');
      const remainder = headerBuffer.subarray(headerEnd + 4);
      headerBuffer = Buffer.alloc(0);

      const statusLine = headerText.split('\r\n')[0] ?? '';
      const statusMatch = /^HTTP\/1\.1\s+(\d{3})\s*(.*)$/.exec(statusLine);
      const statusCode = statusMatch?.[1] === undefined ? 0 : Number(statusMatch[1]);
      if (statusCode !== 101) {
        // Wait briefly for any error body if not already present, or report immediately.
        const bodyText = remainder.toString('utf8').trim();
        let message = statusLine || 'upgrade refused by local agent';
        if (bodyText !== '') {
          try {
            const parsed = HttpErrorPayloadSchema.safeParse(JSON.parse(bodyText));
            if (parsed.success && parsed.data.detail !== undefined) {
              const tag =
                parsed.data.failure ?? parsed.data.refusal ?? `HTTP ${statusCode}`;
              message = `${tag}: ${parsed.data.detail}`;
            }
          } catch {
            message = `${statusLine}: ${bodyText}`;
          }
        }
        finish(1, message);
        return;
      }

      upgraded = true;
      process.stdin.on('data', onStdinData);
      process.stdin.on('end', onStdinEnd);
      process.stdin.on('error', onStdinError);
      process.stdin.resume();

      if (remainder.byteLength > 0) handleFramedBytes(remainder);
    });

    socket.on('error', (error: Error) => {
      finish(1, `agent socket error: ${error.message}`);
    });

    socket.on('close', () => {
      if (!settled) {
        if (localHalfClosed && remoteHalfClosed) finish(0);
        else finish(1, 'connection to local agent closed unexpectedly');
      }
    });
  });
}
