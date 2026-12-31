import type { RealtimeContract } from 'stitchkit';
import type { RealtimeServer } from 'stitchkit/server';
import { PROTOCOL_1_MAX_STREAM_TOTAL_BYTES } from '../../../contracts/src/protocol/bounds.ts';
import {
  WIRE_PROTOCOL_CALLER_PROCESS_VERSION,
  WIRE_PROTOCOL_VERSION,
} from '../../../contracts/src/protocol/protocol-version.ts';
import type { SshAccept, SshTargetAck } from '../../../contracts/src/protocol/ssh.ts';
import { toBase64StreamChunk } from '../../../contracts/src/protocol/stream.ts';
import type { wireContract } from '../../../contracts/src/realtime-contract.ts';
import { callerProgramName } from '../service/audit-summary.ts';
import type { ServiceSink } from '../service/broker.ts';
import type { Audit } from './audit.ts';
import type { WireIdentity } from './contracts.ts';
import type { Registry } from './registry.ts';
import type { SshSink } from './ssh.ts';
import type { StreamSink } from './streams.ts';

/** Per-socket direct emitter for server-to-client `ssh:accept` acknowledgements (single-socket, not room broadcast). */
export type SshAcceptTarget = (
  request: SshAccept,
  acknowledge: (ack: SshTargetAck) => void,
) => void;

/** The broker's side of the socket: what the routers emit through. */
export type WireRealtime =
  typeof wireContract extends RealtimeContract<infer ToClient, infer ToServer>
    ? RealtimeServer<ToClient, ToServer, WireIdentity>
    : never;

/** Where a stream router's frames go: the socket of the node they are addressed to, and the journal. */
export function streamSink(
  realtime: Pick<WireRealtime, 'to'>,
  audit: Pick<Audit, 'write'>,
  registry: Pick<Registry, 'protocolVersionOf'>,
): StreamSink {
  return {
    invoke: (socketId, invocation) => {
      const peerProtocol = registry.protocolVersionOf(socketId) ?? 1;
      if (peerProtocol < WIRE_PROTOCOL_CALLER_PROCESS_VERSION) {
        const { callerProcess: _omitted, ...compatOpen } = invocation.open;
        const limits =
          invocation.limits.maxStreamBytes > PROTOCOL_1_MAX_STREAM_TOTAL_BYTES
            ? { ...invocation.limits, maxStreamBytes: PROTOCOL_1_MAX_STREAM_TOTAL_BYTES }
            : invocation.limits;
        realtime.to(socketId).emit('stream:invoke', { open: compatOpen, limits });
        return;
      }
      realtime.to(socketId).emit('stream:invoke', invocation);
    },
    head: (socketId, head) => {
      realtime.to(socketId).emit('stream:head', head);
    },
    chunk: (socketId, chunk) => {
      const peerProtocol = registry.protocolVersionOf(socketId) ?? 1;
      const outbound =
        peerProtocol < WIRE_PROTOCOL_VERSION && chunk.encoding === 'raw'
          ? toBase64StreamChunk(chunk)
          : chunk;
      realtime.to(socketId).emit('stream:chunk', outbound);
    },
    window: (socketId, window) => {
      realtime.to(socketId).emit('stream:window', window);
    },
    cancel: (socketId, cancel) => {
      realtime.to(socketId).emit('stream:cancel', cancel);
    },
    end: (socketId, end) => {
      const peerProtocol = registry.protocolVersionOf(socketId) ?? 1;
      if (
        peerProtocol < WIRE_PROTOCOL_CALLER_PROCESS_VERSION &&
        end.planned !== undefined
      ) {
        const { planned: _omitted, ...compatEnd } = end;
        realtime.to(socketId).emit('stream:end', compatEnd);
        return;
      }
      realtime.to(socketId).emit('stream:end', end);
    },
    error: (socketId, error) => {
      const peerProtocol = registry.protocolVersionOf(socketId) ?? 1;
      if (peerProtocol < WIRE_PROTOCOL_CALLER_PROCESS_VERSION) {
        const { delivery: _omitted, ...compatError } = error;
        realtime.to(socketId).emit('stream:error', compatError);
        return;
      }
      realtime.to(socketId).emit('stream:error', error);
    },
    terminal: (event) => audit.write({ kind: 'stream-terminal', ...event }),
  };
}

/** Where a service router's calls go: the serving node's socket, and the journal. */
export function serviceSink(
  realtime: WireRealtime,
  audit: Audit,
  registry: Registry,
): ServiceSink {
  return {
    audit: (call, phase, outcome, facts) => {
      const callerProgram = callerProgramName(call.callerProcess);
      audit.write({
        kind: 'service',
        id: call.id,
        ...(call.traceId === undefined ? {} : { traceId: call.traceId }),
        ...(callerProgram === undefined ? {} : { callerProgram }),
        from: call.from,
        to: call.to,
        service: call.service,
        operation: call.operation,
        phase,
        outcome,
        ...facts,
      });
    },
    target: (node) => registry.serverFor(node)?.socketId,
    targetProtocol: (node) => {
      const socketId = registry.serverFor(node)?.socketId;
      return socketId === undefined
        ? undefined
        : (registry.protocolVersionOf(socketId) ?? 1);
    },
    invoke: (socket, call) => {
      const peerProtocol = registry.protocolVersionOf(socket) ?? 1;
      if (
        peerProtocol < WIRE_PROTOCOL_CALLER_PROCESS_VERSION &&
        call.callerProcess !== undefined
      ) {
        const { callerProcess: _omitted, ...compatCall } = call;
        realtime.to(socket).emit('service:invoke', compatCall);
        return;
      }
      realtime.to(socket).emit('service:invoke', call);
    },
    result: (socket, result) => {
      realtime.to(socket).emit('service:result', result);
    },
    cancel: (socket, id, to, origin) => {
      realtime.to(socket).emit('service:cancel', { id, to, origin });
    },
  };
}

/** Where the SSH router's frames go: strictly the bound socket and metadata-only audit journal. */
export function sshSink(
  realtime: WireRealtime,
  audit: Audit,
  acceptTargets: ReadonlyMap<string, SshAcceptTarget>,
): SshSink {
  return {
    accept: (socketId, request, acknowledge) => {
      const target = acceptTargets.get(socketId);
      if (target === undefined) {
        acknowledge({
          accepted: false,
          failure: 'transport',
          refusal: 'none',
          retryAfterMs: null,
          transportCause: 'target-offline',
          detail: 'target socket is gone',
          initialWindowBytes: null,
        });
        return;
      }
      target(request, acknowledge);
    },
    data: (socketId, frame) => {
      realtime.to(socketId).emit('ssh:data', frame);
    },
    window: (socketId, frame) => {
      realtime.to(socketId).emit('ssh:window', frame);
    },
    halfClose: (socketId, frame) => {
      realtime.to(socketId).emit('ssh:half-close', frame);
    },
    close: (socketId, frame) => {
      realtime.to(socketId).emit('ssh:close', frame);
    },
    auditOpen: (event) => audit.write({ kind: 'ssh-open', ...event }),
    auditClose: (event) => audit.write({ kind: 'ssh-close', ...event }),
  };
}
