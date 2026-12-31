/** The broker configuration: nodes, grants, topics, namespaces and admission. */

import { z } from 'zod';
import { FleetTrustSchema } from '../../../contracts/src/fleet/bundle.ts';
import {
  DEFAULT_STREAM_SLOW_CONSUMER_TIMEOUT_MS,
  MAX_AUDIT_FILE_BYTES,
  MAX_AUDIT_GENERATIONS,
  MAX_FRAME_BYTES,
  MAX_NODES,
  MAX_RETAINED_BYTES_TOTAL,
  MAX_STREAM_CHUNK_BYTES,
  MAX_STREAM_TOTAL_BYTES,
  MAX_STREAM_WINDOW_BYTES,
  MAX_TOPIC_RETAINED_BYTES,
} from '../../../contracts/src/protocol/bounds.ts';
import { TopicNameSchema } from '../../../contracts/src/protocol/event.ts';
import {
  CommandNameSchema,
  IpAddressSchema,
  NodeIdSchema,
  NodeZoneSchema,
} from '../../../contracts/src/protocol/identity.ts';
import { AbsoluteFilePathSchema } from '../../../contracts/src/protocol/paths.ts';
import {
  SSH_DEFAULT_IDLE_TIMEOUT_MS,
  SSH_DEFAULT_MAX_LIFETIME_MS,
  SSH_DEFAULT_MAX_SESSIONS_PER_PAIR,
  SSH_DEFAULT_MAX_SESSIONS_PER_TARGET,
  SSH_DEFAULT_MAX_SESSIONS_TOTAL,
  SSH_DEFAULT_SLOW_CONSUMER_TIMEOUT_MS,
  SSH_DEFAULT_WINDOW_BYTES,
  SSH_MAX_IDLE_TIMEOUT_MS,
  SSH_MAX_LIFETIME_MS,
  SSH_MAX_WINDOW_BYTES,
} from '../../../contracts/src/protocol/ssh.ts';
import {
  isTopicInNamespace,
  MAX_DECLARED_TOPICS,
  namespacesOverlap,
  TopicDeclarationSchema,
  TopicNamespaceSchema,
} from '../../../contracts/src/protocol/topic.ts';
import { ServiceNamespaceSchema } from '../../../contracts/src/service/declaration.ts';
import { ServiceGrantsSchema } from '../../../contracts/src/service/policy-schema.ts';

import { paths } from './paths.ts';

const TokenDigestSchema = z.string().regex(/^[0-9a-f]{64}$/);

const BrokerNodeSchema = z
  .object({
    id: NodeIdSchema,
    /** At most two active digests permit a bounded overlap while a token is rotated. */
    tokenSha256s: z.array(TokenDigestSchema).min(1).max(2),
    note: z.string().default(''),
    /**
     * Which side of the trust boundary this node's machine stands on (`NodeZoneSchema`). A broker
     * that keeps a fleet bundle writes it from the manifest. Absent, the roster has not been told:
     * the node is served as inner, the way every node was before zones existed, and `/health` names
     * it with `zone: null` so the gap is read rather than assumed.
     */
    zone: NodeZoneSchema.optional(),
    /**
     * The machine this credential belongs to, by address. Present, a handshake from any other
     * address is refused even with a valid token: a token copied off the machine does not work from
     * somewhere else. Absent, the credential is not bound — the right shape for a machine without a
     * fixed address.
     */
    addresses: z.array(IpAddressSchema).min(1).max(16).optional(),
  })
  .strict();

/**
 * What a broker grant can authorise. `peer` is the observation half (round-trip time to a node);
 * command execution is granted per command in `commandGrants` below, because a grant that cannot
 * name the operation cannot be read as authorising one.
 */
const CapabilityOperationSchema = z.enum(['peer', 'stream', 'publish', 'subscribe']);
export type CapabilityOperation = z.infer<typeof CapabilityOperationSchema>;

const CapabilityGrantSchema = z
  .object({
    operation: CapabilityOperationSchema,
    targets: z
      .array(z.union([NodeIdSchema, z.literal('*')]))
      .min(1)
      .max(128),
  })
  .strict();

/**
 * Who may run WHICH declared command on which node.
 *
 * The command is part of the grant, not a detail the node discovers afterwards. A wildcard exists
 * for targets, deliberately, because a fleet's node list changes and a command's meaning does not —
 * but there is no wildcard for the command itself: `command: '*'` would be exactly a
 * blanket permission, and a table that can say "anything" is a table nobody reads.
 */
const CommandGrantSchema = z
  .object({
    caller: NodeIdSchema,
    targets: z
      .array(z.union([NodeIdSchema, z.literal('*')]))
      .min(1)
      .max(128),
    command: CommandNameSchema,
  })
  .strict();

/**
 * Explicit named-pair authorization for the narrow SSH byte-stream exception (ADR 0015).
 * Wildcard targets and outer callers are forbidden; the target node must also opt in locally.
 */
const SshGrantSchema = z
  .object({
    caller: NodeIdSchema,
    target: NodeIdSchema,
  })
  .strict();

/**
 * A namespace the fleet grants to one producer: that producer may declare topics inside it, and the
 * named nodes may read them. The grant carries what the fleet decides — who sends to whom, how many
 * topics fit, how much retained memory they may cost this broker. The names and profiles inside it
 * belong to the owner of the producing application, who declares them without asking anyone.
 */
const TopicNamespaceGrantSchema = z
  .object({
    producer: NodeIdSchema,
    subscribers: z.array(NodeIdSchema).min(1).max(256),
    maxTopics: z.number().int().min(1).max(MAX_DECLARED_TOPICS),
    maxRetainedBytes: z.number().int().min(0).max(MAX_TOPIC_RETAINED_BYTES).default(0),
  })
  .strict()
  .superRefine((grant, ctx) => {
    if (new Set(grant.subscribers).size !== grant.subscribers.length) {
      ctx.addIssue({
        code: 'custom',
        path: ['subscribers'],
        message: 'namespace subscribers must be unique',
      });
    }
  });
export type TopicNamespaceGrant = z.infer<typeof TopicNamespaceGrantSchema>;

/**
 * How large the journal may get before it is rolled over, and how many rolled generations survive.
 *
 * By size and not by age. A quiet broker with a small journal is not a problem anybody has, so an
 * age bound would defend something that does not hurt and cost a second knob and a timer; size
 * answers the failure that actually happened — an append-only file with no end, on a disk with one.
 *
 * The defaults keep at most 512 MiB of history, which is about a day and a half on a busy broker: a
 * journal that has forgotten last evening by morning has forgotten the thing people open it for.
 * Rolled generations are kept compressed, about an eighth of their size, so that history takes under
 * 100 MiB of the disk. The active file is not compressed, which is why it is small and many
 * generations stand behind it rather than the other way round.
 */
const AUDIT_ROTATION_FIELD_SCHEMAS = {
  /** The active file never exceeds this: the switch happens BEFORE the line that would. */
  maxBytes: z
    .number()
    .int()
    .min(64 * 1024)
    .max(MAX_AUDIT_FILE_BYTES),
  /** Rolled generations kept beside the active file. At least one: after a crash the torn active
   *  file is moved aside into a generation before writing resumes, and with nowhere to move it
   *  the journal refuses to open — a broker that cannot start is worse than one rolled file. */
  keep: z.number().int().min(1).max(MAX_AUDIT_GENERATIONS),
} as const;

export const AuditRotationOverridesSchema = z
  .strictObject(AUDIT_ROTATION_FIELD_SCHEMAS)
  .partial();

export const AuditRotationSchema = z
  .object({
    maxBytes: AUDIT_ROTATION_FIELD_SCHEMAS.maxBytes.default(32 * 1024 * 1024),
    keep: AUDIT_ROTATION_FIELD_SCHEMAS.keep.default(15),
  })
  .strict()
  .prefault({});
export type AuditRotation = z.infer<typeof AuditRotationSchema>;

const BROKER_ADMISSION_FIELD_SCHEMAS = {
  maxInflightPerNode: z.number().int().min(1).max(1_024),
  maxCallsPerMinutePerNode: z.number().int().min(1).max(60_000),
  maxFrameBytes: z
    .number()
    .int()
    .min(64 * 1024)
    .max(MAX_FRAME_BYTES),
  maxStreamsTotal: z.number().int().min(1).max(4_096),
  maxStreamsPerCaller: z.number().int().min(1).max(1_024),
  maxStreamsPerProducer: z.number().int().min(1).max(1_024),
  maxStreamOpensPerMinute: z.number().int().min(1).max(60_000),
  maxStreamChunkBytes: z.number().int().min(1_024).max(MAX_STREAM_CHUNK_BYTES),
  maxStreamWindowBytes: z.number().int().min(1_024).max(MAX_STREAM_WINDOW_BYTES),
  maxStreamBytes: z.number().int().min(1_024).max(MAX_STREAM_TOTAL_BYTES),
  streamSlowConsumerTimeoutMs: z.number().int().min(1_000).max(300_000),
  maxTopics: z.number().int().min(1).max(4_096),
  maxEventSubscriptionsTotal: z.number().int().min(1).max(65_536),
  /** How often one node may OPEN a subscription, as opposed to how many it may hold. Sized
   *  against measured fleet behaviour — a live node sits near 180/min — so the ceiling bounds a
   *  runaway without refusing anything real on the day it ships. */
  maxEventSubscribesPerMinute: z.number().int().min(1).max(60_000),
  /** Broker-wide cap on concurrent in-flight unary service calls across the fleet. */
  maxServiceCallsTotal: z.number().int().min(1).max(4_096),
  /** Per-caller cap on concurrent in-flight unary service calls so one node cannot starve others. */
  maxServiceCallsPerCaller: z.number().int().min(1).max(1_024),
  /** The ceiling on every topic ring added together — the one place that answers "how much memory
   *  can retention cost this broker" without reading every topic. */
  maxRetainedBytesTotal: z.number().int().min(0).max(MAX_RETAINED_BYTES_TOTAL),
  /** Broker-wide cap on concurrent active SSH sessions (ADR 0015). */
  maxSshSessionsTotal: z.number().int().min(1).max(1_024),
  /** Per caller-target pair cap on concurrent SSH sessions (default 4). */
  maxSshSessionsPerPair: z.number().int().min(1).max(64),
  /** Per target node cap on concurrent SSH sessions (default 16). */
  maxSshSessionsPerTarget: z.number().int().min(1).max(256),
  /** Per-direction credit window on SSH sessions (default 256 KiB, max 1 MiB). */
  sshWindowBytes: z.number().int().min(4_096).max(SSH_MAX_WINDOW_BYTES),
  /** Maximum SSH session lifetime (default 24 hours). */
  sshMaxLifetimeMs: z.number().int().min(1_000).max(SSH_MAX_LIFETIME_MS),
  /** Maximum SSH idle time without data in either direction (default 1 hour). */
  sshIdleTimeoutMs: z.number().int().min(1_000).max(SSH_MAX_IDLE_TIMEOUT_MS),
  /** Deadline before tearing down a stalled SSH reader at zero credit (default 30 seconds). */
  sshSlowConsumerTimeoutMs: z.number().int().min(1_000).max(300_000),
} as const;

export const BrokerAdmissionOverridesSchema = z
  .strictObject(BROKER_ADMISSION_FIELD_SCHEMAS)
  .partial();

const BrokerAdmissionSchema = z
  .object({
    maxInflightPerNode: BROKER_ADMISSION_FIELD_SCHEMAS.maxInflightPerNode.default(32),
    maxCallsPerMinutePerNode:
      BROKER_ADMISSION_FIELD_SCHEMAS.maxCallsPerMinutePerNode.default(600),
    maxFrameBytes: BROKER_ADMISSION_FIELD_SCHEMAS.maxFrameBytes.default(MAX_FRAME_BYTES),
    maxStreamsTotal: BROKER_ADMISSION_FIELD_SCHEMAS.maxStreamsTotal.default(128),
    maxStreamsPerCaller: BROKER_ADMISSION_FIELD_SCHEMAS.maxStreamsPerCaller.default(8),
    maxStreamsPerProducer:
      BROKER_ADMISSION_FIELD_SCHEMAS.maxStreamsPerProducer.default(16),
    maxStreamOpensPerMinute:
      BROKER_ADMISSION_FIELD_SCHEMAS.maxStreamOpensPerMinute.default(120),
    maxStreamChunkBytes: BROKER_ADMISSION_FIELD_SCHEMAS.maxStreamChunkBytes.default(
      32 * 1024,
    ),
    maxStreamWindowBytes: BROKER_ADMISSION_FIELD_SCHEMAS.maxStreamWindowBytes.default(
      MAX_STREAM_WINDOW_BYTES,
    ),
    maxStreamBytes: BROKER_ADMISSION_FIELD_SCHEMAS.maxStreamBytes.default(
      1024 * 1024 * 1024,
    ),
    streamSlowConsumerTimeoutMs:
      BROKER_ADMISSION_FIELD_SCHEMAS.streamSlowConsumerTimeoutMs.default(
        DEFAULT_STREAM_SLOW_CONSUMER_TIMEOUT_MS,
      ),
    maxTopics: BROKER_ADMISSION_FIELD_SCHEMAS.maxTopics.default(256),
    maxEventSubscriptionsTotal:
      BROKER_ADMISSION_FIELD_SCHEMAS.maxEventSubscriptionsTotal.default(1_024),
    maxEventSubscribesPerMinute:
      BROKER_ADMISSION_FIELD_SCHEMAS.maxEventSubscribesPerMinute.default(600),
    maxServiceCallsTotal:
      BROKER_ADMISSION_FIELD_SCHEMAS.maxServiceCallsTotal.default(256),
    maxServiceCallsPerCaller:
      BROKER_ADMISSION_FIELD_SCHEMAS.maxServiceCallsPerCaller.default(64),
    maxRetainedBytesTotal: BROKER_ADMISSION_FIELD_SCHEMAS.maxRetainedBytesTotal.default(
      64 * 1024 * 1024,
    ),
    maxSshSessionsTotal: BROKER_ADMISSION_FIELD_SCHEMAS.maxSshSessionsTotal.default(
      SSH_DEFAULT_MAX_SESSIONS_TOTAL,
    ),
    maxSshSessionsPerPair: BROKER_ADMISSION_FIELD_SCHEMAS.maxSshSessionsPerPair.default(
      SSH_DEFAULT_MAX_SESSIONS_PER_PAIR,
    ),
    maxSshSessionsPerTarget:
      BROKER_ADMISSION_FIELD_SCHEMAS.maxSshSessionsPerTarget.default(
        SSH_DEFAULT_MAX_SESSIONS_PER_TARGET,
      ),
    sshWindowBytes: BROKER_ADMISSION_FIELD_SCHEMAS.sshWindowBytes.default(
      SSH_DEFAULT_WINDOW_BYTES,
    ),
    sshMaxLifetimeMs: BROKER_ADMISSION_FIELD_SCHEMAS.sshMaxLifetimeMs.default(
      SSH_DEFAULT_MAX_LIFETIME_MS,
    ),
    sshIdleTimeoutMs: BROKER_ADMISSION_FIELD_SCHEMAS.sshIdleTimeoutMs.default(
      SSH_DEFAULT_IDLE_TIMEOUT_MS,
    ),
    sshSlowConsumerTimeoutMs:
      BROKER_ADMISSION_FIELD_SCHEMAS.sshSlowConsumerTimeoutMs.default(
        SSH_DEFAULT_SLOW_CONSUMER_TIMEOUT_MS,
      ),
  })
  .strict()
  .prefault({});

/**
 * Where this broker takes its fleet tables from, when it takes them from a signed fleet bundle.
 *
 * Present, the broker keeps the newest bundle signed by one of these keys, hands each connecting
 * node the part it may hold, and projects `capabilities`, `commandGrants`, `serviceGrants`, `topics`,
 * `topicNamespaces` and `serviceNamespaces` from it for the nodes on its own roster. The roster,
 * credentials, admission and audit stay this machine's.
 */
const BrokerFleetSchema = z.strictObject({
  trust: FleetTrustSchema,
  copy: z.string().min(1).max(1024).default(paths.brokerFleetCopy),
  pollMs: z.number().int().min(200).max(300_000).default(5_000),
});
export type BrokerFleet = z.infer<typeof BrokerFleetSchema>;

export const BrokerConfigSchema = z
  .object({
    fleet: BrokerFleetSchema.optional(),
    /** Loopback by default. TLS and the public edge belong to the reverse proxy in front, which
     *  already renews certificates for everything else on that box. */
    host: z.string().default('127.0.0.1'),
    port: z.number().int().min(1).max(65_535).default(8790),
    /**
     * The broker encrypts by itself with this certificate, for a machine without a public name and a
     * proxy. Its nodes name the same certificate. Absent, it speaks plain HTTP to the proxy in front.
     */
    tls: z
      .strictObject({ certificate: AbsoluteFilePathSchema, key: AbsoluteFilePathSchema })
      .optional(),
    nodes: z.array(BrokerNodeSchema).min(1).max(MAX_NODES),
    /**
     * Token digests this broker refuses whoever presents them, whatever the roster says. Revoking is
     * adding the digest here: a roster rewritten later from what a node still holds cannot bring a
     * revoked credential back, because this list wins.
     */
    revokedTokenSha256s: z.array(TokenDigestSchema).max(256).default([]),
    /**
     * Who may do what to whom, per operation. Absent key = that node may do nothing.
     *
     * Default-deny is the whole point. A broker reachable from the internet with an open policy
     * would turn one stolen token into remote execution on every machine at once. `rpc`, `stream`,
     * `publish` and `subscribe` grant no authority to one another.
     */
    capabilities: z
      .record(NodeIdSchema, z.array(CapabilityGrantSchema).max(32))
      .default({}),
    commandGrants: z.array(CommandGrantSchema).max(512).default([]),
    sshGrants: z.array(SshGrantSchema).max(256).default([]),
    serviceGrants: ServiceGrantsSchema.default([]),
    /**
     * Service-name prefixes each node may serve and grant callers for itself. A node declares the
     * grants for its owners' services inside these; see `ServiceGrantRegistry`.
     */
    serviceNamespaces: z
      .record(NodeIdSchema, z.array(ServiceNamespaceSchema).max(16))
      .default({}),
    topics: z.record(TopicNameSchema, TopicDeclarationSchema).default({}),
    /** Namespaces whose topics their producer declares itself. See `TopicNamespaceGrantSchema`. */
    topicNamespaces: z
      .record(TopicNamespaceSchema, TopicNamespaceGrantSchema)
      .default({}),
    admission: BrokerAdmissionSchema,
    /** Every admission decision and every dispatch, append-only. Not optional: a channel that can
     *  run commands on other machines and keeps no record is not one you can reason about later. */
    auditPath: z.string().default(paths.audit),
    auditQueueLimit: z.number().int().min(1).max(65_536).default(4_096),
    auditRotate: AuditRotationSchema,
  })
  .strict()
  .superRefine((config, ctx) => {
    const ids = new Set(config.nodes.map((node) => node.id));
    if (ids.size !== config.nodes.length) {
      ctx.addIssue({
        code: 'custom',
        path: ['nodes'],
        message: 'node ids must be unique',
      });
    }
    // An outer node answers calls and reads only what it produces. A grant that makes it a caller,
    // a prober or a reader of someone else is refused where it is written, not only where it is used.
    const outer = new Set(
      config.nodes.filter((node) => node.zone === 'outer').map((node) => node.id),
    );
    const callerIssue = (node: string, path: Array<string | number>): void => {
      if (outer.has(node))
        ctx.addIssue({
          code: 'custom',
          path,
          message: `'${node}' is an outer node: it is granted no calls`,
        });
    };
    const readerIssue = (
      node: string,
      producer: string,
      path: Array<string | number>,
    ): void => {
      if (outer.has(node) && node !== producer)
        ctx.addIssue({
          code: 'custom',
          path,
          message: `'${node}' is an outer node: it reads only what it produces`,
        });
    };
    for (const [source, grants] of Object.entries(config.capabilities))
      for (const [index, grant] of grants.entries()) {
        const path = ['capabilities', source, index];
        if (grant.operation === 'peer' || grant.operation === 'stream')
          callerIssue(source, path);
        else if (grant.operation === 'subscribe')
          for (const target of grant.targets) readerIssue(source, target, path);
        else if (outer.has(source) && grant.targets.some((target) => target !== source))
          ctx.addIssue({
            code: 'custom',
            path,
            message: `'${source}' is an outer node: it publishes only its own topics`,
          });
      }
    for (const [index, grant] of config.commandGrants.entries())
      callerIssue(grant.caller, ['commandGrants', index, 'caller']);
    for (const [index, grant] of config.sshGrants.entries()) {
      callerIssue(grant.caller, ['sshGrants', index, 'caller']);
      if (!ids.has(grant.caller)) {
        ctx.addIssue({
          code: 'custom',
          path: ['sshGrants', index, 'caller'],
          message: `ssh caller '${grant.caller}' is not registered`,
        });
      }
      if (!ids.has(grant.target)) {
        ctx.addIssue({
          code: 'custom',
          path: ['sshGrants', index, 'target'],
          message: `ssh target '${grant.target}' is not registered`,
        });
      }
    }
    for (const [index, grant] of config.serviceGrants.entries())
      callerIssue(grant.caller, ['serviceGrants', index, 'caller']);
    for (const [name, topic] of Object.entries(config.topics))
      for (const subscriber of topic.subscribers)
        readerIssue(subscriber, topic.producer, ['topics', name, 'subscribers']);
    for (const [prefix, grant] of Object.entries(config.topicNamespaces))
      for (const subscriber of grant.subscribers)
        readerIssue(subscriber, grant.producer, [
          'topicNamespaces',
          prefix,
          'subscribers',
        ]);
    const validatePolicy = (
      source: string,
      targets: string[],
      path: Array<string | number>,
    ): void => {
      if (!ids.has(source)) {
        ctx.addIssue({
          code: 'custom',
          path,
          message: `policy source '${source}' is not registered`,
        });
      }
      for (const target of targets) {
        if (target !== '*' && !ids.has(target)) {
          ctx.addIssue({
            code: 'custom',
            path,
            message: `policy target '${target}' is not registered`,
          });
        }
      }
    };
    for (const [source, grants] of Object.entries(config.capabilities)) {
      for (const [index, grant] of grants.entries()) {
        validatePolicy(source, grant.targets, ['capabilities', source, index, 'targets']);
      }
    }
    const namespaces = Object.entries(config.topicNamespaces);
    // The budget is what the broker must be ready to hold, not what happens to be declared today:
    // every namespace counts at its ceiling, so no owner's declaration can outgrow the process.
    const topicBudget =
      Object.keys(config.topics).length +
      namespaces.reduce((total, [, grant]) => total + grant.maxTopics, 0);
    if (topicBudget > config.admission.maxTopics) {
      ctx.addIssue({
        code: 'custom',
        path: ['topics'],
        message: `topic count exceeds broker admission limit (${topicBudget} counting every namespace at its ceiling, limit ${config.admission.maxTopics})`,
      });
    }
    const retainedTotal =
      Object.values(config.topics).reduce(
        (total, topic) => total + topic.retain.maxBytes,
        0,
      ) + namespaces.reduce((total, [, grant]) => total + grant.maxRetainedBytes, 0);
    if (retainedTotal > config.admission.maxRetainedBytesTotal) {
      ctx.addIssue({
        code: 'custom',
        path: ['topics'],
        message: `topic retention sums to ${retainedTotal} bytes, above the broker limit of ${config.admission.maxRetainedBytesTotal}`,
      });
    }
    for (const [name, topic] of Object.entries(config.topics)) {
      if (!ids.has(topic.producer)) {
        ctx.addIssue({
          code: 'custom',
          path: ['topics', name, 'producer'],
          message: 'producer is not registered',
        });
      }
      for (const [index, subscriber] of topic.subscribers.entries()) {
        if (!ids.has(subscriber)) {
          ctx.addIssue({
            code: 'custom',
            path: ['topics', name, 'subscribers', index],
            message: 'subscriber is not registered',
          });
        }
      }
      // A fleet topic inside another producer's namespace would give one name two producers.
      for (const [prefix, grant] of namespaces)
        if (isTopicInNamespace(prefix, name) && grant.producer !== topic.producer)
          ctx.addIssue({
            code: 'custom',
            path: ['topics', name],
            message: `topic lies inside namespace '${prefix}', which is granted to ${grant.producer}`,
          });
    }
    for (const [index, [prefix, grant]] of namespaces.entries()) {
      if (!ids.has(grant.producer))
        ctx.addIssue({
          code: 'custom',
          path: ['topicNamespaces', prefix, 'producer'],
          message: 'producer is not registered',
        });
      for (const subscriber of grant.subscribers)
        if (!ids.has(subscriber))
          ctx.addIssue({
            code: 'custom',
            path: ['topicNamespaces', prefix, 'subscribers'],
            message: `subscriber '${subscriber}' is not registered`,
          });
      // Overlap is refused outright rather than resolved by precedence: with two namespaces able
      // to hold one name, which producer owns it would depend on which declared first.
      for (const [other] of namespaces.slice(index + 1))
        if (namespacesOverlap(prefix, other))
          ctx.addIssue({
            code: 'custom',
            path: ['topicNamespaces', prefix],
            message: `namespace overlaps '${other}': one name could belong to both`,
          });
    }
    // Service namespaces may repeat across nodes: one owner runs the same service on many machines,
    // and each node grants calls only to itself, so two nodes never contend for one grant.
    for (const [node, prefixes] of Object.entries(config.serviceNamespaces)) {
      if (!ids.has(node))
        ctx.addIssue({
          code: 'custom',
          path: ['serviceNamespaces', node],
          message: 'node is not registered',
        });
      if (new Set(prefixes).size !== prefixes.length)
        ctx.addIssue({
          code: 'custom',
          path: ['serviceNamespaces', node],
          message: 'service namespaces must be unique',
        });
    }
  })
  .transform(({ capabilities, ...config }) => ({ ...config, capabilities }));
export type BrokerConfig = z.infer<typeof BrokerConfigSchema>;
