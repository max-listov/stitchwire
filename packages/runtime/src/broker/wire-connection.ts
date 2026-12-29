import {
  FleetPublishAckSchema,
  FleetSyncAckSchema,
} from '../../../contracts/src/fleet/bundle.ts';
import type { BrokerHealth } from '../../../contracts/src/protocol/broker-health.ts';
import type {
  Failure,
  Refusal,
  TransportCause,
} from '../../../contracts/src/protocol/failure.ts';
import { type NodeId, nowIso } from '../../../contracts/src/protocol/identity.ts';
import type { Presence } from '../../../contracts/src/protocol/presence.ts';
import {
  DEFAULT_WIRE_PROTOCOL_WINDOW,
  type ProtocolWindow,
} from '../../../contracts/src/protocol/protocol-version.ts';
import type { Invocation } from '../../../contracts/src/protocol/rpc.ts';
import {
  isServiceAnswer,
  isValidJson,
} from '../../../contracts/src/service/contracts.ts';
import { ServiceDeclareAckSchema } from '../../../contracts/src/service/declaration.ts';
import { wireLogger } from '../logger.ts';
import { RELEASE_VERSION } from '../release-version.ts';
import { observeLaneVolume } from '../transport/lane-volume.ts';
import type { Audit } from './audit.ts';
import { bindDevice, turnAway } from './device-connection.ts';
import type { DeviceRegistry } from './devices.ts';
import {
  type EventPlaneDeps,
  handlePublish,
  handleSubscribe,
  handleTopicDeclare,
  handleUnsubscribe,
} from './handlers/events.ts';
import { handleCall, type RpcPlaneDeps } from './handlers/rpc.ts';
import { handleStreamOpen, type StreamPlaneDeps } from './handlers/streams.ts';
import type { Registry } from './registry.ts';
import type { WireRealtime } from './sinks.ts';
import type { BrokerTransportObservation } from './transport-observation.ts';
import type { WireParts } from './wire-parts.ts';

function auditCall(
  audit: Audit,
  invocation: Invocation,
  accepted: boolean,
  failure: Failure,
  refusal: Refusal,
  transportCause: TransportCause | null,
  detail: string,
): void {
  const [command = ''] = invocation.argv;
  audit.write({
    kind: 'call',
    id: invocation.id,
    from: invocation.from,
    to: invocation.to,
    command,
    argc: invocation.argv.length - 1,
    argvBytes: Buffer.byteLength(invocation.argv.join('\0')),
    stdinBytes: invocation.stdin === null ? 0 : Buffer.byteLength(invocation.stdin),
    accepted,
    failure,
    refusal,
    transportCause,
    detail,
  });
}

/**
 * The room every inner node's socket joins. Presence is announced to this room and nowhere else: an
 * outer node learns the fleet from nothing it is sent.
 */
const PRESENCE_ROOM = 'zone:inner';

/**
 * What happens when a node connects: it is registered and announced, each frame it sends is handed
 * to the plane that decides it, and when it leaves everything it held is released in one place.
 * The plane's decision lives in `handlers/`; the socket, and the contract that types each payload,
 * stay here.
 */
export function bindConnections(input: {
  realtime: WireRealtime;
  registry: Registry;
  devices: DeviceRegistry;
  /** Where this broker listens for other machines, for an invitation; see `listenedAddresses`. */
  listens: () => readonly string[];
  audit: Audit;
  parts: WireParts;
  transportObservation: BrokerTransportObservation;
  presence: () => Presence[];
  presenceOf: (nodeId: NodeId) => Presence | undefined;
  /** The whole `/health` snapshot, as a reader on this machine gets it. */
  health: () => BrokerHealth;
  /** Effective broker release version announced in `broker:welcome`. */
  brokerVersion?: string;
  /** Supported protocol window announced in `broker:welcome`. */
  protocolWindow?: ProtocolWindow;
}): void {
  const {
    realtime,
    registry,
    devices,
    listens,
    audit,
    parts,
    transportObservation,
    presence,
    presenceOf,
    health,
  } = input;
  const brokerVersion = input.brokerVersion ?? RELEASE_VERSION;
  const protocolWindow = input.protocolWindow ?? DEFAULT_WIRE_PROTOCOL_WINDOW;
  const {
    calls,
    peers,
    streams,
    eventTargets,
    eventsRouter,
    commands,
    fleet,
    serviceGrants,
    serviceRouter,
  } = parts;

  const rpcPlaneDeps: RpcPlaneDeps = {
    audit,
    registry,
    calls,
    commands,
    dispatch: (socketId, invocation) =>
      realtime.to(socketId).emit('rpc:invoke', invocation),
    auditCall,
  };
  const eventPlaneDeps: EventPlaneDeps = { audit, registry, eventsRouter };
  const streamPlaneDeps: StreamPlaneDeps = {
    audit,
    registry,
    streams,
    // Configured grants plus owner-declared ones, exactly what unary calls read.
    serviceGrants: () => serviceGrants.grants(),
    deviceNodes: (device) => devices.nodesOf(device),
  };
  const welcome = { brokerVersion, protocolVersion: protocolWindow.current };

  /**
   * One node's presence, sent live — built from the same row the roster answers with.
   *
   * Both notices, connect and disconnect, carry the version the roster reports. A consumer keeping
   * its own roster from the event stream would otherwise drift from the one it can ask for —
   * "three views that agree until they do not", which the fold exists to prevent.
   */
  const announce = (nodeId: string): void => {
    const row = presenceOf(nodeId);
    if (row !== undefined) realtime.to(PRESENCE_ROOM).emit('node:presence', row);
  };

  realtime.onConnection((connection) => {
    const { raw, events } = connection;
    const identity = raw.data;
    if (identity.kind === 'refused-device') {
      turnAway(connection, identity);
      return;
    }
    if (identity.kind === 'device') {
      bindDevice(connection, identity, {
        audit,
        devices,
        parts,
        streamPlane: streamPlaneDeps,
        welcome,
      });
      return;
    }
    const { nodeId, serves, version, protocolVersion } = identity;
    const stopVolume = observeLaneVolume(
      raw.id,
      nodeId,
      raw.conn,
      transportObservation.volume,
    );
    const since = nowIso();
    const outer = registry.isOuter(nodeId);
    events.on('service:call', (call) => {
      // Inner nodes validate request JSON at their own local door; outer nodes are untrusted wire
      // peers so the broker enforces JSON syntax before routing or emitting policy replies.
      if (outer && !isValidJson(call.payload)) {
        wireLogger.error('[wire] realtime event rejected', {
          direction: 'server-inbound',
          event: 'service:call',
          nodeId,
          detail: 'outer node sent non-JSON service request payload',
        });
        audit.write({
          kind: 'protocol-rejected',
          direction: 'server-inbound',
          event: 'service:call',
        });
        return;
      }
      serviceRouter.call(raw.id, nodeId, call);
    });
    events.on('service:result', (result) => {
      // Inner executors validate owner response JSON with ServiceOutcomeSchema before emitting;
      // outer nodes are untrusted wire peers so the broker refuses non-JSON response payloads here.
      if (
        outer &&
        result.outcome.status === 'response' &&
        !isServiceAnswer(result.outcome.httpStatus, result.outcome.payload)
      ) {
        wireLogger.error('[wire] realtime event rejected', {
          direction: 'server-inbound',
          event: 'service:result',
          nodeId,
          detail: 'outer node sent non-JSON service response payload',
        });
        audit.write({
          kind: 'protocol-rejected',
          direction: 'server-inbound',
          event: 'service:result',
        });
        return;
      }
      serviceRouter.result(raw.id, result);
    });
    events.on('service:cancel', (cancel) =>
      serviceRouter.cancel(raw.id, cancel.id, cancel.origin),
    );

    registry.attach(raw.id, { socketId: raw.id, nodeId, serves, version, since });
    // Tell the admitted node this broker's release and protocol version synchronously before any
    // presence broadcast or `nodes:list` acknowledgement so its release standing settles promptly.
    // Sent point-to-point (never to `PRESENCE_ROOM`) so outer nodes learn zero roster topology.
    events.emit('broker:welcome', welcome);
    // Joined before the first announcement, so an inner node hears its own arrival like everyone's.
    if (!outer) void raw.join(PRESENCE_ROOM);
    eventTargets.set(raw.id, (delivery, acknowledge) => {
      if (delivery.kind === 'event') {
        events.emit('event:event', delivery.value, acknowledge);
      } else if (delivery.kind === 'gap') {
        events.emit('event:gap', delivery.value, acknowledge);
      } else {
        events.emit('event:error', delivery.value, acknowledge);
      }
    });
    audit.write({ kind: 'connect', nodeId, serves, version, protocolVersion });
    announce(nodeId);

    events.on('peer:probe', (request) => {
      peers.open(
        raw.id,
        nodeId,
        registry.serverFor(request.to)?.socketId,
        registry.mayPerform('peer', nodeId, request.to),
        request.id,
      );
    });
    events.on('peer:echo', (reply) => peers.answer(raw.id, reply.id));

    events.on('rpc:call', (invocation, acknowledge) =>
      handleCall(rpcPlaneDeps, nodeId, raw.id, invocation, acknowledge),
    );
    // A caller withdrawing: stop the work on the target, and settle this side as cancelled.
    events.on('rpc:cancel', (cancel) => commands.cancel(raw.id, cancel));
    events.on('rpc:result', (result, acknowledge) =>
      acknowledge({ ok: commands.answer(raw.id, nodeId, result) }),
    );

    // The roster for an inner node; for an outer node, its own row and nothing else.
    events.on('nodes:list', (acknowledge) => {
      if (outer) {
        const own = presenceOf(nodeId);
        acknowledge(own === undefined ? [] : [own]);
        return;
      }
      acknowledge(presence());
    });

    // The whole snapshot is the fleet's map: an inner node reads it over its own lane, an outer one
    // is told why not.
    events.on('broker:health', (acknowledge) => {
      const refusal = registry.outerRefusal(
        nodeId,
        'read the broker health of the fleet',
      );
      acknowledge(
        refusal === null
          ? { status: 'read', health: health() }
          : { status: 'refused', detail: refusal },
      );
    });

    // The opening decision lives in `handlers/streams.ts`; the five frame handlers below are
    // one-line delegations and stay where the contract types them.
    events.on('stream:open', (request, acknowledge) =>
      handleStreamOpen(streamPlaneDeps, nodeId, raw.id, request, acknowledge),
    );
    events.on('stream:window', (window, acknowledge) => {
      acknowledge(streams.window(raw.id, nodeId, window));
    });
    events.on('stream:head', (head, acknowledge) => {
      acknowledge(streams.head(raw.id, nodeId, head));
    });
    events.on('stream:chunk', (chunk, acknowledge) => {
      acknowledge(streams.chunk(raw.id, nodeId, chunk));
    });
    events.on('stream:cancel', (cancel, acknowledge) => {
      acknowledge(streams.cancel(raw.id, nodeId, cancel));
    });
    events.on('stream:end', (end, acknowledge) => {
      acknowledge(streams.end(raw.id, nodeId, end));
    });
    events.on('stream:error', (error, acknowledge) => {
      acknowledge(streams.error(raw.id, nodeId, error));
    });

    events.on('event:subscribe', (request, acknowledge) =>
      handleSubscribe(eventPlaneDeps, nodeId, raw.id, request, acknowledge),
    );
    events.on('event:unsubscribe', (request, acknowledge) =>
      handleUnsubscribe(eventPlaneDeps, nodeId, raw.id, request, acknowledge),
    );
    events.on('event:publish', (event, acknowledge) =>
      handlePublish(eventPlaneDeps, nodeId, raw.id, event, acknowledge),
    );
    events.on('event:declare', (request, acknowledge) =>
      handleTopicDeclare(eventPlaneDeps, nodeId, request, acknowledge),
    );
    // A serving node states who may call its owners' services; each grant gets its verdict.
    events.on('service:declare', (request, acknowledge) => {
      const ack = serviceGrants.declare(nodeId, request);
      audit.write({
        kind: 'service-declare',
        target: nodeId,
        accepted: ack.accepted,
        refused: ack.refused.length,
        detail: ack.refused
          .slice(0, 8)
          .map((refusal) => `${refusal.service} ← ${refusal.caller}: ${refusal.detail}`)
          .join('; '),
      });
      acknowledge(ServiceDeclareAckSchema.parse(ack));
    });
    // The inviting node is one the device calls, so a node that answers no calls has no use for one.
    const deviceRefusal =
      registry.outerRefusal(nodeId, 'have devices') ??
      (serves ? null : `${nodeId} serves nothing a device could call`);
    const refusedDevices = (detail: string) => ({ status: 'refused' as const, detail });
    events.on('device:invite', ({ nodes }, acknowledge) =>
      acknowledge(
        deviceRefusal === null
          ? devices.invite(nodeId, nodes, listens())
          : refusedDevices(deviceRefusal),
      ),
    );
    events.on('device:list', (acknowledge) =>
      acknowledge(
        deviceRefusal === null ? devices.list(nodeId) : refusedDevices(deviceRefusal),
      ),
    );
    events.on('device:revoke', ({ device }, acknowledge) =>
      acknowledge(
        deviceRefusal === null
          ? devices.revoke(nodeId, device)
          : refusedDevices(deviceRefusal),
      ),
    );
    // The fleet bundle: any node may ask for the part it may hold, and hand on a newer one.
    events.on('fleet:sync', (request, acknowledge) =>
      acknowledge(FleetSyncAckSchema.parse(fleet.sync(nodeId, request))),
    );
    // An outer node keeps only its own part, so it has no edition to hand on and is not asked to.
    events.on('fleet:publish', (request, acknowledge) => {
      const refusal = registry.outerRefusal(nodeId, 'publish a fleet edition');
      acknowledge(
        FleetPublishAckSchema.parse(
          refusal === null
            ? fleet.publish(nodeId, request)
            : fleet.refusePublish(nodeId, request, refusal),
        ),
      );
    });

    raw.on('disconnect', (reason: string) => {
      stopVolume();
      serviceRouter.disconnect(raw.id);
      // Recorded before `detach`, and for every disconnect including this broker's own shutdown:
      // a reader asking "why is that node not here" is otherwise left to infer it from silence.
      const observedAt = nowIso();
      registry.recordDeparture(nodeId, reason, observedAt);
      transportObservation.recordDisconnect(nodeId, reason, observedAt);
      registry.detach(raw.id);
      peers.disconnect(raw.id);
      eventTargets.delete(raw.id);
      streams.disconnect(raw.id);
      eventsRouter.disconnect(raw.id, nodeId);
      commands.disconnect(raw.id);
      announce(nodeId);
    });
  });
}
