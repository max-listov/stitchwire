import { defineRealtimeContract } from 'stitchkit';
import { z } from 'zod';
import {
  DeviceInviteAckSchema,
  DeviceInviteSchema,
  DeviceListAckSchema,
  DeviceRefusedSchema,
  DeviceRevokeAckSchema,
  DeviceRevokeSchema,
} from './device/contracts.ts';
import {
  FleetOfferSchema,
  FleetPublishAckSchema,
  FleetPublishSchema,
  FleetSyncAckSchema,
  FleetSyncSchema,
} from './fleet/bundle.ts';
import { PeerEchoSchema, PeerProbeSchema, PeerReplySchema } from './peer-contract.ts';
import { MAX_NODES } from './protocol/bounds.ts';
import { BrokerHealthReadSchema } from './protocol/broker-health.ts';
import { DirectAnnounceSchema, DirectPeerHintsSchema } from './protocol/direct.ts';
import {
  EventAckSchema,
  EventDeliveryAckSchema,
  EventErrorSchema,
  EventFrameSchema,
  EventGapSchema,
  EventPublishSchema,
  EventSubscribeSchema,
  EventUnsubscribeSchema,
} from './protocol/event.ts';
import { PresenceSchema } from './protocol/presence.ts';
import { BrokerWelcomeSchema } from './protocol/protocol-version.ts';
import {
  AdmissionSchema,
  CancelSchema,
  InvocationSchema,
  ResultSchema,
} from './protocol/rpc.ts';
import {
  SshAcceptSchema,
  SshAdmissionSchema,
  SshCloseSchema,
  SshDataSchema,
  SshHalfCloseSchema,
  SshOpenSchema,
  SshTargetAckSchema,
  SshWindowSchema,
} from './protocol/ssh.ts';
import {
  StreamAckSchema,
  StreamAdmissionSchema,
  StreamCancelSchema,
  StreamChunkSchema,
  StreamEndSchema,
  StreamErrorSchema,
  StreamHeadSchema,
  StreamInvokeSchema,
  StreamOpenSchema,
  StreamWindowSchema,
} from './protocol/stream.ts';
import { EventDeclareAckSchema, EventDeclareSchema } from './protocol/topic.ts';
import {
  ServiceCancelSchema,
  WireServiceResultSchema,
  WireServiceRouteSchema,
} from './service/contracts.ts';
import { ServiceDeclareAckSchema, ServiceDeclareSchema } from './service/declaration.ts';

export const wireContract = defineRealtimeContract({
  serverToClient: {
    /** Broker → newly admitted node: the broker's own release and wire protocol version. */
    'broker:welcome': { args: z.tuple([BrokerWelcomeSchema]) },
    /** Broker → a device it turns away, before it closes the connection. */
    'device:refused': { args: z.tuple([DeviceRefusedSchema]) },
    'service:invoke': { args: z.tuple([WireServiceRouteSchema]) },
    'service:result': { args: z.tuple([WireServiceResultSchema]) },
    'service:cancel': { args: z.tuple([ServiceCancelSchema]) },
    'peer:echo': { args: z.tuple([PeerEchoSchema]) },
    'peer:result': { args: z.tuple([PeerReplySchema]) },
    /** Broker → the node that must run it. */
    'rpc:invoke': { args: z.tuple([InvocationSchema]) },
    /** Broker → the node that asked. */
    'rpc:result': { args: z.tuple([ResultSchema]) },
    /** Broker → the node running it: the caller withdrew. */
    'rpc:cancel': { args: z.tuple([CancelSchema]) },
    /** Broker → everyone: a node arrived or left. */
    'node:presence': { args: z.tuple([PresenceSchema]) },
    'stream:invoke': { args: z.tuple([StreamInvokeSchema]) },
    'stream:head': { args: z.tuple([StreamHeadSchema]) },
    'stream:chunk': { args: z.tuple([StreamChunkSchema]) },
    'stream:window': { args: z.tuple([StreamWindowSchema]) },
    'stream:cancel': { args: z.tuple([StreamCancelSchema]) },
    'stream:end': { args: z.tuple([StreamEndSchema]) },
    'stream:error': { args: z.tuple([StreamErrorSchema]) },
    'event:event': { args: z.tuple([EventFrameSchema]), ack: EventDeliveryAckSchema },
    'event:gap': { args: z.tuple([EventGapSchema]), ack: EventDeliveryAckSchema },
    'event:error': { args: z.tuple([EventErrorSchema]), ack: EventDeliveryAckSchema },
    /** Broker → every node: a newer fleet bundle is kept here. */
    'fleet:offer': { args: z.tuple([FleetOfferSchema]) },
    /** Broker → declaring node (protocol 2): updated verdict after an in-place broker policy update. */
    'service:declare-ack': { args: z.tuple([ServiceDeclareAckSchema]) },
    /** Broker → declaring producer (protocol 2): updated verdict after an in-place broker topic update. */
    'event:declare-ack': { args: z.tuple([EventDeclareAckSchema]) },
    /** Broker → consenting target node: open a loopback SSH session to its own sshd (protocol 2). */
    'ssh:accept': { args: z.tuple([SshAcceptSchema]), ack: SshTargetAckSchema },
    'ssh:data': { args: z.tuple([SshDataSchema]) },
    'ssh:window': { args: z.tuple([SshWindowSchema]) },
    'ssh:half-close': { args: z.tuple([SshHalfCloseSchema]) },
    'ssh:close': { args: z.tuple([SshCloseSchema]) },
    /** Broker → protocol-2 inner nodes: untrusted LAN routing hints for direct mTLS peers. */
    'direct:peers': { args: z.tuple([DirectPeerHintsSchema]) },
  },
  clientToServer: {
    'service:call': { args: z.tuple([WireServiceRouteSchema]) },
    'service:result': { args: z.tuple([WireServiceResultSchema]) },
    'service:cancel': { args: z.tuple([ServiceCancelSchema]) },
    'peer:probe': { args: z.tuple([PeerProbeSchema]) },
    'peer:echo': { args: z.tuple([PeerEchoSchema]) },
    /** Caller → broker. The ack is admission only. */
    'rpc:call': { args: z.tuple([InvocationSchema]), ack: AdmissionSchema },
    /** Executor → broker, to be routed back to the caller. */
    'rpc:result': {
      args: z.tuple([ResultSchema]),
      ack: z.object({ ok: z.boolean() }).strict(),
    },
    /** Caller → broker: stop waiting, and stop the work. */
    'rpc:cancel': { args: z.tuple([CancelSchema]) },
    /** Anyone → broker: who is on the wire right now. */
    'nodes:list': { args: z.tuple([]), ack: z.array(PresenceSchema).max(MAX_NODES) },
    /** Inner node → broker: the broker's whole health snapshot, as `/health` gives it on its machine. */
    'broker:health': { args: z.tuple([]), ack: BrokerHealthReadSchema },
    'stream:open': { args: z.tuple([StreamOpenSchema]), ack: StreamAdmissionSchema },
    /** Producer → broker, for the stream of a device: the owner's status, before the first chunk. */
    'stream:head': { args: z.tuple([StreamHeadSchema]), ack: StreamAckSchema },
    'stream:chunk': { args: z.tuple([StreamChunkSchema]), ack: StreamAckSchema },
    'stream:window': { args: z.tuple([StreamWindowSchema]), ack: StreamAckSchema },
    'stream:cancel': { args: z.tuple([StreamCancelSchema]), ack: StreamAckSchema },
    'stream:end': { args: z.tuple([StreamEndSchema]), ack: StreamAckSchema },
    'stream:error': { args: z.tuple([StreamErrorSchema]), ack: StreamAckSchema },
    'event:subscribe': { args: z.tuple([EventSubscribeSchema]), ack: EventAckSchema },
    'event:unsubscribe': { args: z.tuple([EventUnsubscribeSchema]), ack: EventAckSchema },
    'event:publish': { args: z.tuple([EventPublishSchema]), ack: EventAckSchema },
    /** Producer → broker: the complete set of topics its owner declares, sent on every connect. */
    'event:declare': { args: z.tuple([EventDeclareSchema]), ack: EventDeclareAckSchema },
    /** Serving node → broker: the complete set of grants to call it that its owners declare. */
    'service:declare': {
      args: z.tuple([ServiceDeclareSchema]),
      ack: ServiceDeclareAckSchema,
    },
    /** Inner node → broker: let one device in, tell which are in, put one out. */
    'device:invite': { args: z.tuple([DeviceInviteSchema]), ack: DeviceInviteAckSchema },
    'device:list': { args: z.tuple([]), ack: DeviceListAckSchema },
    'device:revoke': { args: z.tuple([DeviceRevokeSchema]), ack: DeviceRevokeAckSchema },
    /** Node → broker, on connect and on offer: the fleet bundle edition it keeps. */
    'fleet:sync': { args: z.tuple([FleetSyncSchema]), ack: FleetSyncAckSchema },
    /** Any node → broker: a complete signed fleet bundle to keep and hand on. */
    'fleet:publish': { args: z.tuple([FleetPublishSchema]), ack: FleetPublishAckSchema },
    /** Caller → broker: request an authorized SSH byte stream to a target node (protocol 2). */
    'ssh:open': { args: z.tuple([SshOpenSchema]), ack: SshAdmissionSchema },
    'ssh:data': { args: z.tuple([SshDataSchema]) },
    'ssh:window': { args: z.tuple([SshWindowSchema]) },
    'ssh:half-close': { args: z.tuple([SshHalfCloseSchema]) },
    'ssh:close': { args: z.tuple([SshCloseSchema]) },
    /** Inner node → broker: advertise private LAN direct mTLS endpoints (protocol 2). */
    'direct:announce': { args: z.tuple([DirectAnnounceSchema]) },
  },
});
