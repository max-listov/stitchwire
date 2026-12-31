import type { DevicePermission } from '../../../../contracts/src/device/contracts.ts';
import { PROTOCOL_1_MAX_STREAM_TOTAL_BYTES } from '../../../../contracts/src/protocol/bounds.ts';
import {
  NOT_REFUSED,
  policyRefusal,
  type Refused,
  transportFailure,
  unclassifiedFailure,
} from '../../../../contracts/src/protocol/failure.ts';
import type { NodeId } from '../../../../contracts/src/protocol/identity.ts';
import {
  WIRE_PROTOCOL_CALLER_PROCESS_VERSION,
  WIRE_PROTOCOL_VERSION,
} from '../../../../contracts/src/protocol/protocol-version.ts';
import type {
  StreamAdmission,
  StreamOpen,
} from '../../../../contracts/src/protocol/stream.ts';
import type { ServiceGrant } from '../../../../contracts/src/service/policy-schema.ts';
import { callerProgramName } from '../../service/audit-summary.ts';
import { authorizeServiceRoute } from '../../service/policy.ts';
import type { Audit } from '../audit.ts';
import type { Registry } from '../registry.ts';
import type { StreamRouter } from '../streams.ts';

/** What the stream plane's opening decision touches, named so it can leave the connection closure. */
export interface StreamPlaneDeps {
  readonly audit: Audit;
  readonly registry: Registry;
  readonly streams: StreamRouter;
  /**
   * Read at every opening, never captured: a service stream is authorised by the same live grants as
   * a unary call — configured ones and those its serving node declared for its owners. A captured
   * list would hold only the configured ones, so every stream of an owner-declared service would be
   * refused while unary calls to the same service passed.
   */
  readonly serviceGrants: () => readonly ServiceGrant[];
  /** The nodes a device may call; undefined for anything that is not a paired device. */
  readonly deviceNodes: (device: NodeId) => readonly NodeId[] | undefined;
  /** Optional permission set restricting a paired device; undefined when unrestricted. */
  readonly devicePermissions?: (
    device: NodeId,
  ) => readonly DevicePermission[] | undefined;
}

/**
 * Single live authorization predicate for an already-open service stream on the broker, shared by
 * in-place broker config updates, `service:declare` replacements and `device:revoke`.
 */
export function isServiceStreamAllowed(
  deps: Pick<StreamPlaneDeps, 'registry' | 'serviceGrants' | 'deviceNodes'>,
  open: StreamOpen,
): boolean {
  if (open.source.kind !== 'service') return true;
  if (deps.registry.isOuter(open.from)) return false;
  const allowedNodes = deps.deviceNodes(open.from);
  if (allowedNodes !== undefined) return allowedNodes.includes(open.to);
  if (open.device === true) return false;
  return (
    authorizeServiceRoute(deps.serviceGrants(), {
      id: open.streamId,
      from: open.from,
      to: open.to,
      service: open.source.service,
      revision: open.source.revision,
      operation: open.source.operation,
      payload: open.source.payload,
      timeoutMs: open.timeoutMs,
    }) !== null
  );
}

export function handleStreamOpen(
  deps: StreamPlaneDeps,
  nodeId: NodeId,
  socketId: string,
  request: StreamOpen,
  acknowledge: (admission: StreamAdmission) => void,
): void {
  // One record shape on both paths — see the same note in the event plane.
  const record = (decision: {
    accepted: boolean;
    refusal: Refused['refusal'];
    transportCause: Refused['transportCause'];
    detail: string;
  }): void => {
    const source = request.source;
    const callerProgram = callerProgramName(request.callerProcess);
    deps.audit.write({
      kind: 'stream-open',
      streamId: request.streamId,
      from: nodeId,
      to: request.to,
      ...(callerProgram === undefined ? {} : { callerProgram }),
      source: source.kind,
      subject:
        source.kind === 'profile'
          ? source.profile
          : `${source.service}:${source.operation}`,
      requestBytes:
        source.kind === 'profile'
          ? Buffer.byteLength(source.args.join('\0')) +
            (source.stdin === null ? 0 : Buffer.byteLength(source.stdin))
          : Buffer.byteLength(source.payload),
      resumeRequested: source.kind === 'profile' && source.cursor !== null,
      ...decision,
    });
  };
  const refuse = (refused: Refused): void => {
    record({
      accepted: false,
      refusal: refused.refusal,
      transportCause: refused.transportCause,
      detail: refused.detail,
    });
    acknowledge({ accepted: false, ...refused, limits: null });
  };
  if (request.from !== nodeId) {
    refuse(
      unclassifiedFailure(
        'rejected',
        `stream envelope claims '${request.from}' on a '${nodeId}' connection`,
      ),
    );
    return;
  }
  const outer = deps.registry.outerRefusal(nodeId, 'open a stream');
  if (outer !== null) {
    refuse(policyRefusal(outer));
    return;
  }
  if (request.devicePermissions !== undefined) {
    refuse(policyRefusal('devicePermissions may only be set by the broker'));
    return;
  }
  // Which services a device may open is for each node it calls; here it is held to its list of nodes.
  const nodes = deps.deviceNodes(nodeId);
  if (
    (nodes !== undefined) !== (request.device === true) ||
    (nodes !== undefined && request.callerProcess !== undefined)
  ) {
    refuse(policyRefusal(`${nodeId} is ${nodes === undefined ? 'not ' : ''}a device`));
    return;
  }
  const permissions = nodes === undefined ? undefined : deps.devicePermissions?.(nodeId);
  const sourceAllowed =
    nodes !== undefined
      ? nodes.includes(request.to) && request.source.kind === 'service'
      : request.source.kind === 'profile'
        ? deps.registry.mayPerform('stream', nodeId, request.to)
        : authorizeServiceRoute(deps.serviceGrants(), {
            id: request.streamId,
            from: request.from,
            to: request.to,
            service: request.source.service,
            revision: request.source.revision,
            operation: request.source.operation,
            payload: request.source.payload,
            timeoutMs: request.timeoutMs,
          }) !== null;
  if (!sourceAllowed) {
    refuse(policyRefusal(`stream policy does not allow ${nodeId} → ${request.to}`));
    return;
  }
  const target = deps.registry.serverFor(request.to);
  if (target === undefined) {
    refuse(
      transportFailure(
        'target-offline',
        `${request.to} holds no serving connection right now`,
      ),
    );
    return;
  }
  // Protocol-1 peers validate `StreamLimitsSchema.maxStreamBytes <= 256 MiB`; cap the negotiated
  // ceiling whenever either endpoint speaks protocol 1 so both `stream:open` ack and `stream:invoke`
  // stay schema-valid across rolling upgrades.
  const callerProtocol = deps.registry.protocolVersionOf(socketId) ?? 1;
  const producerProtocol = deps.registry.protocolVersionOf(target.socketId) ?? 1;
  if (permissions !== undefined && producerProtocol < WIRE_PROTOCOL_VERSION) {
    refuse(policyRefusal('target node does not support device permission sets'));
    return;
  }
  const maxStreamBytesCap =
    callerProtocol < WIRE_PROTOCOL_CALLER_PROCESS_VERSION ||
    producerProtocol < WIRE_PROTOCOL_CALLER_PROCESS_VERSION
      ? PROTOCOL_1_MAX_STREAM_TOTAL_BYTES
      : undefined;
  const outboundRequest: StreamOpen =
    permissions === undefined
      ? request
      : { ...request, devicePermissions: [...permissions] };
  const decision = deps.streams.open(
    outboundRequest,
    socketId,
    target.socketId,
    maxStreamBytesCap,
  );
  if (!decision.accepted) {
    refuse(decision.refused);
    return;
  }
  record({ accepted: true, refusal: 'none', transportCause: null, detail: '' });
  acknowledge({
    accepted: true,
    ...NOT_REFUSED,
    limits: decision.limits,
  });
}
