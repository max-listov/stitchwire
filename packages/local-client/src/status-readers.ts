/**
 * Forward-compatible readers of the local door's `/status` and a broker's `/health`.
 *
 * A fleet runs more than one release, so a reader meets answers written by a newer one. It ignores a
 * field it does not know, it takes a value of an enumerated field it does not know as `unrecognized`,
 * and it does not count rows: the response body is bounded by bytes. The writers stay strict — these
 * schemas are built beside them and never change them. Browser-safe: `zod` and pure contracts only.
 */
import { z } from 'zod';
import { LocalBrokerHealthUnavailableReasonSchema } from '../../contracts/src/door/broker-health.ts';
import { LocalVersionSchema } from '../../contracts/src/door/common.ts';
import { LocalEventDeliveryCountsSchema } from '../../contracts/src/door/results.ts';
import {
  LocalStateBundleLaneSchema,
  LocalStateBundleSchema,
  LocalStateEndSchema,
  LocalStateEventsSchema,
  LocalStateLaneSchema,
  LocalStateSnapshotSchema,
} from '../../contracts/src/door/state.ts';
import {
  AdmissionStatusSchema,
  AllowedCommandStatusSchema,
  ApplicationResourcesSchema,
  ApplicationStatusSchema,
  AuditJournalSchema,
  ConfigOriginSchema,
  DeviceRevocationStatusSchema,
  EventNamespacesStatusSchema,
  EventSubscriptionStatusSchema,
  EventsStatusSchema,
  EventTopicSubscriptionsSchema,
  JournalAnomalySchema,
  JournalRecoverySchema,
  LaneEventSubscriptionsSchema,
  LaneFailureSchema,
  LocalStatusSchema,
  QuarantinedFileSchema,
  ServiceDeclarationsStatusSchema,
  ServiceDescriptorReadingSchema,
  ServiceIngressRefusalSchema,
  ServiceLaneDeclarationSchema,
  ServiceLocalRefusalSchema,
  ServicesStatusSchema,
  StreamProfileStatusSchema,
  TopicDeclarationsStatusSchema,
  TopicDescriptorReadingSchema,
  TopicLaneDeclarationSchema,
  AuditStatusSchema as WriterAuditStatusSchema,
  LaneStatusSchema as WriterLaneStatusSchema,
} from '../../contracts/src/door/status.ts';
import {
  FleetConfigStateSchema as WriterFleetConfigStateSchema,
  FleetEditionStatusSchema as WriterFleetEditionStatusSchema,
  FleetNodeStatusSchema as WriterFleetNodeStatusSchema,
} from '../../contracts/src/fleet/status.ts';
import {
  BrokerHealthContractSchema,
  BrokerHealthWithheldSchema,
  EventLoopDelaySnapshotSchema,
  TransportObservationSnapshotSchema,
} from '../../contracts/src/protocol/broker-health.ts';
import {
  DirectEndpointSchema,
  DirectPeerStatusSchema,
  DirectStatusSchema,
} from '../../contracts/src/protocol/direct.ts';
import { NodeZoneSchema } from '../../contracts/src/protocol/identity.ts';
import { lazySchema } from '../../contracts/src/protocol/lazy-schema.ts';
import {
  CountryCodeSchema,
  DepartureKindSchema,
  DepartureSchema,
  PresenceSchema,
} from '../../contracts/src/protocol/presence.ts';
import { ProtocolWindowReaderSchema } from '../../contracts/src/protocol/protocol-version.ts';
import {
  BehindBySchema,
  ReleaseStandingSchema,
} from '../../contracts/src/protocol/release.ts';
import { EventDeclareRefusalSchema } from '../../contracts/src/protocol/topic.ts';
import { ServiceDeclareRefusalSchema } from '../../contracts/src/service/declaration.ts';

/**
 * What a reader makes of an enumerated value its release does not know. It is not `unknown`, which
 * writers already send to say they do not know something; a decision that meets `unrecognized`
 * treats it as unknown or failed, never as fine.
 */
type Unrecognized = 'unrecognized';
const unrecognized = (): Unrecognized => 'unrecognized';

/** A writer's enum as a reader takes it: one of its values, or `unrecognized` for any other string. */
function knownOrUnrecognized<T extends Readonly<Record<string, string>>>(
  known: z.ZodEnum<T>,
) {
  return z.union([known, z.string().transform(unrecognized)]);
}

const BehindByReaderSchema = lazySchema(() =>
  knownOrUnrecognized(BehindBySchema.unwrap()).nullable(),
);

const PresenceReaderSchema = lazySchema(() =>
  PresenceSchema.extend({
    behind: BehindByReaderSchema,
    // A broker from before zones writes none: its roster states no zone, which `null` already means.
    zone: knownOrUnrecognized(NodeZoneSchema).nullable().default(null),
    // A broker from before country observation writes none; unknown/private peers report null.
    country: CountryCodeSchema.nullable().optional(),
    departure: DepartureSchema.extend({ kind: knownOrUnrecognized(DepartureKindSchema) })
      .strip()
      .nullable(),
  }).strip(),
);

const ApplicationStatusReaderSchema = lazySchema(() =>
  ApplicationStatusSchema.extend({
    resources: ApplicationResourcesSchema.strip(),
  }).strip(),
);

const DirectStatusReaderSchema = lazySchema(() => {
  const peer = DirectPeerStatusSchema.shape;
  return DirectStatusSchema.extend({
    listening: z.array(DirectEndpointSchema.strip()),
    peers: z.array(
      DirectPeerStatusSchema.extend({
        state: knownOrUnrecognized(peer.state),
        endpoint: DirectEndpointSchema.strip().nullable(),
        source: knownOrUnrecognized(peer.source.unwrap()).nullable(),
      }).strip(),
    ),
  }).strip();
});

const JournalAnomalyReaderSchema = lazySchema(() => {
  const anomaly = JournalAnomalySchema.shape;
  return JournalAnomalySchema.extend({
    reason: knownOrUnrecognized(anomaly.reason),
    position: knownOrUnrecognized(anomaly.position),
  }).strip();
});

/** Forward-compatible reader for audit journal status. */
export const AuditStatusSchema = lazySchema(() =>
  WriterAuditStatusSchema.extend({
    recovery: JournalRecoverySchema.extend({
      firstAnomaly: JournalAnomalyReaderSchema.optional(),
      lastAnomaly: JournalAnomalyReaderSchema.optional(),
      quarantined: z
        .array(
          QuarantinedFileSchema.extend({
            reason: knownOrUnrecognized(
              QuarantinedFileSchema.shape.reason.unwrap(),
            ).optional(),
          }).strip(),
        )
        .readonly()
        .optional(),
    })
      .strip()
      .optional(),
    // A writer from before compressed generations states neither: absent, never a measured zero.
    journal: AuditJournalSchema.extend({
      totalBytes: AuditJournalSchema.shape.totalBytes.optional(),
      compressionFailures: AuditJournalSchema.shape.compressionFailures.optional(),
    }).strip(),
  }).strip(),
);
export type AuditStatus = z.output<typeof AuditStatusSchema>;

/** Forward-compatible reader for one broker lane status. */
export const LaneStatusSchema = lazySchema(() =>
  WriterLaneStatusSchema.extend({
    eventSubscriptions: LaneEventSubscriptionsSchema.strip(),
    presence: knownOrUnrecognized(WriterLaneStatusSchema.shape.presence),
    lastFailure: LaneFailureSchema.strip().nullable(),
  }).strip(),
);
export type LaneStatus = z.output<typeof LaneStatusSchema>;

/** Whether a configuration matches its kept edition, as a reader takes it. */
export const FleetConfigStateSchema = lazySchema(() =>
  knownOrUnrecognized(WriterFleetConfigStateSchema),
);
export type FleetConfigState = z.output<typeof FleetConfigStateSchema>;

/** Forward-compatible reader for a broker's fleet bundle edition status. */
export const FleetEditionStatusSchema = lazySchema(() =>
  WriterFleetEditionStatusSchema.extend({
    config: FleetConfigStateSchema,
  }).strip(),
);
export type FleetEditionStatus = z.output<typeof FleetEditionStatusSchema>;

/** Forward-compatible reader for a node's fleet bundle status including per-lane sync states. */
export const FleetNodeStatusSchema = lazySchema(() =>
  WriterFleetNodeStatusSchema.extend({
    config: FleetConfigStateSchema,
    copy: knownOrUnrecognized(WriterFleetNodeStatusSchema.shape.copy),
    lanes: z.array(WriterFleetNodeStatusSchema.shape.lanes.element.strip()),
  }).strip(),
);
export type FleetNodeStatus = z.output<typeof FleetNodeStatusSchema>;

/** Forward-compatible reader for the local door `/status` response. */
export const StatusResultSchema = lazySchema(() => {
  const descriptorState = knownOrUnrecognized(TopicDescriptorReadingSchema.shape.state);
  const refusedTopics = z.array(EventDeclareRefusalSchema.strip());
  const command = AllowedCommandStatusSchema.shape;
  return LocalStatusSchema.extend({
    lanes: z.array(LaneStatusSchema),
    publicationAudit: AuditStatusSchema,
    serviceAudit: AuditStatusSchema.optional(),
    allow: z.array(
      AllowedCommandStatusSchema.extend({
        callerArgs: knownOrUnrecognized(command.callerArgs),
        stdin: knownOrUnrecognized(command.stdin),
      }).strip(),
    ),
    streams: z.array(
      StreamProfileStatusSchema.extend({
        format: knownOrUnrecognized(StreamProfileStatusSchema.shape.format),
      }).strip(),
    ),
    events: EventsStatusSchema.extend({
      namespaces: EventNamespacesStatusSchema.strip(),
      declarations: TopicDeclarationsStatusSchema.extend({
        descriptors: z.array(
          TopicDescriptorReadingSchema.extend({
            state: descriptorState,
          }).strip(),
        ),
        refused: refusedTopics,
        lanes: z.array(
          TopicLaneDeclarationSchema.extend({ refused: refusedTopics }).strip(),
        ),
      }).strip(),
      subscriptions: z.array(EventSubscriptionStatusSchema.strip()),
      topics: z.array(EventTopicSubscriptionsSchema.strip()),
      localDelivery: LocalEventDeliveryCountsSchema.strip().optional(),
    }).strip(),
    services: ServicesStatusSchema.extend({
      declarations: ServiceDeclarationsStatusSchema.extend({
        descriptors: z.array(
          ServiceDescriptorReadingSchema.extend({
            state: descriptorState,
          }).strip(),
        ),
        refused: z.array(ServiceLocalRefusalSchema.strip()),
        lanes: z.array(
          ServiceLaneDeclarationSchema.extend({
            refused: z.array(ServiceDeclareRefusalSchema.strip()),
          }).strip(),
        ),
      }).strip(),
      ingressRefusals: z.array(ServiceIngressRefusalSchema.strip()).optional(),
    }).strip(),
    bundle: FleetNodeStatusSchema,
    admission: AdmissionStatusSchema.strip(),
    config: ConfigOriginSchema.strip().nullable(),
    release: ReleaseStandingSchema.strip(),
    application: ApplicationStatusReaderSchema,
    nodes: z.array(PresenceReaderSchema),
    direct: DirectStatusReaderSchema.optional(),
    devices: DeviceRevocationStatusSchema.strip().optional(),
  }).strip();
});
export type StatusResult = z.output<typeof StatusResultSchema>;

/** Forward-compatible reader for a `/wire/state` push snapshot (`client.followState()`). */
export const DoorStateSnapshotSchema = lazySchema(() => {
  const descriptorState = knownOrUnrecognized(TopicDescriptorReadingSchema.shape.state);
  const refusedTopics = z.array(EventDeclareRefusalSchema.strip());
  const command = AllowedCommandStatusSchema.shape;
  return LocalStateSnapshotSchema.extend({
    lanes: z.array(
      LocalStateLaneSchema.extend({
        presence: knownOrUnrecognized(LocalStateLaneSchema.shape.presence),
        lastFailure: LaneFailureSchema.strip().nullable(),
      }).strip(),
    ),
    nodes: z.array(
      PresenceReaderSchema.extend({
        lanes: z.array(z.string()),
      }).strip(),
    ),
    allow: z.array(
      AllowedCommandStatusSchema.extend({
        callerArgs: knownOrUnrecognized(command.callerArgs),
        stdin: knownOrUnrecognized(command.stdin),
      }).strip(),
    ),
    streams: z.array(
      StreamProfileStatusSchema.extend({
        format: knownOrUnrecognized(StreamProfileStatusSchema.shape.format),
      }).strip(),
    ),
    events: LocalStateEventsSchema.extend({
      namespaces: EventNamespacesStatusSchema.strip(),
      declarations: TopicDeclarationsStatusSchema.extend({
        descriptors: z.array(
          TopicDescriptorReadingSchema.extend({
            state: descriptorState,
          }).strip(),
        ),
        refused: refusedTopics,
        lanes: z.array(
          TopicLaneDeclarationSchema.extend({ refused: refusedTopics }).strip(),
        ),
      }).strip(),
    }).strip(),
    services: ServicesStatusSchema.extend({
      declarations: ServiceDeclarationsStatusSchema.extend({
        descriptors: z.array(
          ServiceDescriptorReadingSchema.extend({
            state: descriptorState,
          }).strip(),
        ),
        refused: z.array(ServiceLocalRefusalSchema.strip()),
        lanes: z.array(
          ServiceLaneDeclarationSchema.extend({
            refused: z.array(ServiceDeclareRefusalSchema.strip()),
          }).strip(),
        ),
      }).strip(),
      ingressRefusals: z.array(ServiceIngressRefusalSchema.strip()).optional(),
    }).strip(),
    bundle: LocalStateBundleSchema.extend({
      copy: knownOrUnrecognized(LocalStateBundleSchema.shape.copy),
      config: FleetConfigStateSchema,
      lanes: z.array(LocalStateBundleLaneSchema.strip()),
    }).strip(),
    admission: AdmissionStatusSchema.strip(),
    devices: DeviceRevocationStatusSchema.strip().optional(),
  }).strip();
});
export type DoorStateSnapshot = z.output<typeof DoorStateSnapshotSchema>;

export const DoorStateFrameSchema = lazySchema(() =>
  z.discriminatedUnion('kind', [
    z
      .object({
        v: LocalVersionSchema,
        kind: z.literal('state'),
        state: DoorStateSnapshotSchema,
      })
      .strip(),
    LocalStateEndSchema.extend({
      reason: knownOrUnrecognized(LocalStateEndSchema.shape.reason),
    }).strip(),
  ]),
);
export type DoorStateFrame = z.output<typeof DoorStateFrameSchema>;

// Every state the writer sends, taken from the writer's own list: a state it adds is read as itself.
const EventLoopDelayReaderSchema = lazySchema(() => {
  const knownDelayStates = new Set<string>(
    EventLoopDelaySnapshotSchema.options.map((option) => option.shape.state.value),
  );
  return z.union([
    ...EventLoopDelaySnapshotSchema.options.map((option) => option.strip()),
    // A state of a newer broker carries fields this release cannot interpret; only the fact remains.
    z
      .object({ state: z.string().refine((state) => !knownDelayStates.has(state)) })
      .transform((): { state: Unrecognized } => ({ state: 'unrecognized' })),
  ]);
});

const TransportObservationReaderSchema = lazySchema(() =>
  TransportObservationSnapshotSchema.extend({
    lastDisconnect: TransportObservationSnapshotSchema.shape.lastDisconnect
      .unwrap()
      .strip()
      .nullable(),
    eventLoopDelay: EventLoopDelayReaderSchema,
  }).strip(),
);

/**
 * Forward-compatible reader for the broker `/health` response. The `brokerVersion`, `protocol`,
 * `transport`, `application`, `bundle` and `admission` blocks are optional: a broker of an earlier
 * release that does not write one is still read, and a check that needs the block reports it
 * unknown. Nested objects strip additive fields written by newer releases.
 */
export const BrokerHealthSchema = lazySchema(() => {
  const brokerFleet = BrokerHealthContractSchema.shape.fleet;
  const brokerEvents = BrokerHealthContractSchema.shape.events;
  const brokerTopic = BrokerHealthContractSchema.shape.topics.element;
  return BrokerHealthContractSchema.extend({
    brokerVersion: BrokerHealthContractSchema.shape.brokerVersion.optional(),
    protocol: ProtocolWindowReaderSchema.optional(),
    nodes: z.array(PresenceReaderSchema),
    transport: TransportObservationReaderSchema.optional(),
    audit: AuditStatusSchema,
    fleet: brokerFleet
      .extend({
        machines: z.array(
          brokerFleet.shape.machines.element
            .extend({
              release: ReleaseStandingSchema.strip(),
              behind: BehindByReaderSchema,
            })
            .strip(),
        ),
      })
      .strip(),
    application: ApplicationStatusReaderSchema.optional(),
    bundle: FleetEditionStatusSchema.optional(),
    streams: BrokerHealthContractSchema.shape.streams.strip(),
    events: brokerEvents.extend({ recent: brokerEvents.shape.recent.strip() }).strip(),
    topics: z.array(
      brokerTopic
        .extend({
          source: knownOrUnrecognized(brokerTopic.shape.source),
          publicationMode: knownOrUnrecognized(brokerTopic.shape.publicationMode),
          cadence: brokerTopic.shape.cadence.strip(),
          limits: brokerTopic.shape.limits.strip(),
          retention: brokerTopic.shape.retention.unwrap().strip().nullable(),
        })
        .strip(),
    ),
    admission: BrokerHealthContractSchema.shape.admission.strip().optional(),
  }).strip();
});
export type BrokerHealth = z.output<typeof BrokerHealthSchema>;

/** The withheld `/health` answer a broker gives a reader that is not on its machine. */
export const BrokerHealthWithheldReaderSchema = lazySchema(() =>
  BrokerHealthWithheldSchema.extend({
    fleet: BrokerHealthWithheldSchema.shape.fleet.strip(),
    bundle: BrokerHealthWithheldSchema.shape.bundle.strip(),
  }).strip(),
);

/** A broker's whole snapshot as the local agent read it over its own lane, or why it could not. */
export const BrokerHealthResultSchema = lazySchema(() =>
  z.discriminatedUnion('status', [
    z
      .object({ status: z.literal('read'), lane: z.string(), health: BrokerHealthSchema })
      .strip(),
    z
      .object({
        status: z.literal('unavailable'),
        lane: z.string(),
        reason: knownOrUnrecognized(LocalBrokerHealthUnavailableReasonSchema),
        detail: z.string().nullable(),
      })
      .strip(),
  ]),
);
export type BrokerHealthResult = z.output<typeof BrokerHealthResultSchema>;
