/** The node configuration: its brokers, events, services and fleet. */

import { z } from 'zod';
import { FleetTrustSchema } from '../../../contracts/src/fleet/bundle.ts';
import {
  CommandProfileSchema,
  NodeAdmissionSchema,
  StreamProfileSchema,
} from '../../../contracts/src/node/profiles.ts';
import {
  MAX_NODES,
  MAX_STREAM_TIMEOUT_MS,
} from '../../../contracts/src/protocol/bounds.ts';
import {
  BrokerCertificateSchema,
  certificateRefusal,
} from '../../../contracts/src/protocol/certificate.ts';
import { DirectCertSha256Schema } from '../../../contracts/src/protocol/direct.ts';
import { TopicNameSchema } from '../../../contracts/src/protocol/event.ts';
import {
  CommandNameSchema,
  MAX_NODE_BROKERS,
  NodeIdSchema,
  SLUG_PATTERN,
} from '../../../contracts/src/protocol/identity.ts';
import { LaneUrlSchema } from '../../../contracts/src/protocol/lane-url.ts';
import {
  AbsoluteFilePathSchema,
  UnixSocketPathSchema,
} from '../../../contracts/src/protocol/paths.ts';
import {
  SSH_DEFAULT_IDLE_TIMEOUT_MS,
  SSH_DEFAULT_MAX_LIFETIME_MS,
  SSH_DEFAULT_MAX_SESSIONS_PER_TARGET,
  SSH_MAX_IDLE_TIMEOUT_MS,
  SSH_MAX_LIFETIME_MS,
} from '../../../contracts/src/protocol/ssh.ts';
import { StreamProfileNameSchema } from '../../../contracts/src/protocol/stream.ts';
import {
  MAX_TOPIC_DESCRIPTOR_FILES,
  TopicNamespaceSchema,
} from '../../../contracts/src/protocol/topic.ts';
import {
  MAX_DECLARED_SERVICES,
  ServiceNamespaceSchema,
} from '../../../contracts/src/service/declaration.ts';
import {
  checkServiceBindings,
  ServiceBindingSchema,
  ServiceGrantsSchema,
} from '../../../contracts/src/service/policy-schema.ts';
import { paths } from './paths.ts';

const unique = (values: readonly string[]): boolean =>
  new Set(values).size === values.length;

const NodeEventTopicsSchema = z
  .object({
    publish: z.array(TopicNameSchema).max(256).default([]),
    subscribe: z.array(TopicNameSchema).max(256).default([]),
    /**
     * Namespaces the fleet granted this node. Publishing covers any name inside them that this
     * node's owners declare; subscribing covers any name inside them. Written by the fleet.
     */
    namespaces: z
      .object({
        publish: z.array(TopicNamespaceSchema).max(64).default([]),
        subscribe: z.array(TopicNamespaceSchema).max(64).default([]),
      })
      .strict()
      .prefault({}),
    /**
     * Topic descriptors installed by the owners of this node's applications, as service descriptors
     * are. Written by the owner's installer, not by the fleet: this is where an owner adds a topic.
     */
    descriptors: z
      .array(z.string().min(1).max(1024))
      .max(MAX_TOPIC_DESCRIPTOR_FILES)
      .default([]),
    /**
     * Drop-in directory polled for owner `*.json` topic descriptors without editing `node.json`.
     * Absent defaults to `<dirname(node.json)>/events.d`; `null` explicitly disables drop-in scanning.
     */
    dropInDir: AbsoluteFilePathSchema.nullable().optional(),
  })
  .strict()
  .superRefine((events, ctx) => {
    if (!unique(events.publish)) {
      ctx.addIssue({
        code: 'custom',
        path: ['publish'],
        message: 'publish topics must be unique',
      });
    }
    if (!unique(events.subscribe)) {
      ctx.addIssue({
        code: 'custom',
        path: ['subscribe'],
        message: 'subscribe topics must be unique',
      });
    }
    if (!unique(events.namespaces.publish) || !unique(events.namespaces.subscribe)) {
      ctx.addIssue({
        code: 'custom',
        path: ['namespaces'],
        message: 'namespaces must be unique',
      });
    }
    if (!unique(events.descriptors)) {
      ctx.addIssue({
        code: 'custom',
        path: ['descriptors'],
        message: 'descriptor paths must be unique',
      });
    }
  })
  .prefault({});

/**
 * The services this node runs. `bindings`, `grants` and `namespaces` — the service-name prefixes
 * this node may serve — are written by the fleet. `descriptors` are written by the owners'
 * installers: each names one file declaring a service binding and who may call it
 * (`ServiceDeclarationSchema`). That file is where an owner adds a service or a reader.
 */
const NodeServicesSchema = z
  .strictObject({
    bindings: z.array(ServiceBindingSchema),
    grants: ServiceGrantsSchema,
    namespaces: z.array(ServiceNamespaceSchema).max(16).default([]),
    descriptors: z
      .array(z.string().min(1).max(1024))
      .max(MAX_DECLARED_SERVICES)
      .default([]),
    /**
     * Drop-in directory polled for owner `*.json` service declarations without editing `node.json`.
     * Absent defaults to `<dirname(node.json)>/services.d`; `null` explicitly disables drop-in scanning.
     */
    dropInDir: AbsoluteFilePathSchema.nullable().optional(),
  })
  .superRefine((services, ctx) => {
    checkServiceBindings(services, ctx);
    if (!unique(services.namespaces))
      ctx.addIssue({
        code: 'custom',
        path: ['namespaces'],
        message: 'service namespaces must be unique',
      });
    if (!unique(services.descriptors))
      ctx.addIssue({
        code: 'custom',
        path: ['descriptors'],
        message: 'descriptor paths must be unique',
      });
  });

const BrokerEndpointSchema = z
  .object({
    id: z.string().regex(SLUG_PATTERN),
    url: LaneUrlSchema,
    /** The one certificate this broker shows, for one without a public name. Absent, the public
     *  authorities decide. */
    certificate: BrokerCertificateSchema.optional(),
    token: z.string().min(16).max(256),
    reconnect: z
      .object({
        minDelayMs: z.number().int().min(100).max(60_000),
        maxDelayMs: z.number().int().min(100).max(300_000),
      })
      .strict()
      .refine((value) => value.maxDelayMs >= value.minDelayMs, {
        message: 'maxDelayMs must be greater than or equal to minDelayMs',
      })
      .optional(),
  })
  .strict()
  .superRefine((endpoint, ctx) => {
    const message = certificateRefusal(endpoint);
    if (message !== null)
      ctx.addIssue({ code: 'custom', path: ['certificate'], message });
  });
export type BrokerEndpoint = z.infer<typeof BrokerEndpointSchema>;

/**
 * Where this node takes its fleet tables from, when it takes them from a signed fleet bundle.
 *
 * Absent, the node runs its configuration as written. Present, the fleet tables — `events.publish`,
 * `events.subscribe`, `events.namespaces`, `services.grants`, `services.namespaces` — are projected
 * from the newest bundle signed by one of these keys, and rewritten whenever they differ. The keys
 * are local on purpose: a bundle can never vouch for the key that signed it.
 */
const NodeFleetSchema = z.strictObject({
  trust: FleetTrustSchema,
  /** The copy this node keeps and repairs itself from. */
  copy: z.string().min(1).max(1024).default(paths.fleetCopy),
  /** Further files a bundle may arrive in, read-only — a second delivery path beside the brokers. */
  sources: z.array(z.string().min(1).max(1024)).max(8).default([]),
  pollMs: z.number().int().min(200).max(300_000).default(5_000),
});
export type NodeFleet = z.infer<typeof NodeFleetSchema>;

/**
 * Local opt-in for accepting the narrow SSH byte-stream exception (ADR 0015).
 * Closed by default (`enabled: false`) and never overwritten by fleet bundle projection: a machine
 * whose policy forbids remote terminals keeps `enabled: false` and refuses every session locally.
 */
const NodeSshSchema = z
  .strictObject({
    enabled: z.boolean().default(false),
    /** Loopback port on `127.0.0.1` where this machine's own `sshd` listens (default 22). */
    port: z.number().int().min(1).max(65_535).default(22),
    /** Explicit list of caller node ids permitted to open SSH sessions to this machine. */
    allowCallers: z.array(NodeIdSchema).max(64).default([]),
    /** Concurrent incoming SSH session cap enforced locally on this target node (default 16). */
    maxSessions: z
      .number()
      .int()
      .min(1)
      .max(256)
      .default(SSH_DEFAULT_MAX_SESSIONS_PER_TARGET),
    /** Maximum lifetime enforced locally on this target node (default 24 hours). */
    maxLifetimeMs: z
      .number()
      .int()
      .min(1_000)
      .max(SSH_MAX_LIFETIME_MS)
      .default(SSH_DEFAULT_MAX_LIFETIME_MS),
    /** Idle timeout enforced locally on this target node (default 1 hour). */
    idleTimeoutMs: z
      .number()
      .int()
      .min(1_000)
      .max(SSH_MAX_IDLE_TIMEOUT_MS)
      .default(SSH_DEFAULT_IDLE_TIMEOUT_MS),
  })
  .superRefine((ssh, ctx) => {
    if (!unique(ssh.allowCallers)) {
      ctx.addIssue({
        code: 'custom',
        path: ['allowCallers'],
        message: 'ssh.allowCallers must be unique',
      });
    }
  })
  .prefault({});

/**
 * Local opt-in and fleet-projected peer table for direct LAN mTLS lanes.
 * Closed by default (`enabled: false`): a node that does not opt in opens no listening port,
 * generates no direct certificate, and incurs zero runtime overhead.
 *
 * `peers` and `sshCallers` are projected from the signed fleet bundle and may update in place;
 * listener and credential fields remain local-only and require full replacement on change.
 */
const NodeDirectSchema = z
  .strictObject({
    enabled: z.boolean().default(false),
    /** Listening TCP port on private LAN interfaces (`0` lets the OS pick an ephemeral port). */
    port: z.number().int().min(0).max(65_535).default(0),
    /** `'lan'` binds private RFC1918/ULA interfaces automatically, or an explicit private IP list. */
    bind: z
      .union([z.literal('lan'), z.array(z.string().min(2).max(64)).min(1).max(8)])
      .default('lan'),
    /**
     * How peers are found on the local network when no broker names their address. `'mdns'` answers and
     * asks as DNS-SD `_stitchwire._tcp`; `'off'` sends and opens nothing. Takes effect with `enabled`.
     */
    discovery: z.enum(['mdns', 'off']).default('mdns'),
    /** Explicit opt-in for loopback (`127.0.0.1`/`::1`) bind and dial, used only in isolated tests. */
    allowLoopback: z.boolean().default(false),
    certPath: AbsoluteFilePathSchema.optional(),
    keyPath: AbsoluteFilePathSchema.optional(),
    peersCachePath: AbsoluteFilePathSchema.optional(),
    /** Fleet-projected map of inner peer node ids to their pinned DER SHA-256 certificate digests. */
    peers: z
      .record(NodeIdSchema, z.strictObject({ certSha256: DirectCertSha256Schema }))
      .refine((peers) => Object.keys(peers).length <= MAX_NODES, {
        message: `direct.peers lists at most ${MAX_NODES} nodes`,
      })
      .default({}),
    /** Fleet-projected incoming SSH callers authorized to open direct SSH sessions on this node. */
    sshCallers: z.array(NodeIdSchema).max(MAX_NODES).default([]),
  })
  .superRefine((direct, ctx) => {
    if (!unique(direct.sshCallers)) {
      ctx.addIssue({
        code: 'custom',
        path: ['sshCallers'],
        message: 'direct.sshCallers must be unique',
      });
    }
  })
  .prefault({});

const NodeConfigBaseSchema = z.object({
  fleet: NodeFleetSchema.optional(),
  services: NodeServicesSchema.default({
    bindings: [],
    grants: [],
    namespaces: [],
    descriptors: [],
  }),
  ssh: NodeSshSchema,
  direct: NodeDirectSchema,
  nodeId: NodeIdSchema,
  /** False turns the agent into a caller-only client: it can reach others, nobody can reach it. */
  serves: z.boolean().default(true),
  /** The key obeys the same addressable command-name shape as broker grants. */
  allow: z.record(CommandNameSchema, CommandProfileSchema).default({}),
  streams: z.record(StreamProfileNameSchema, StreamProfileSchema).default({}),
  events: NodeEventTopicsSchema,
  defaultTimeoutMs: z
    .number()
    .int()
    .min(1_000)
    .max(MAX_STREAM_TIMEOUT_MS)
    .default(30_000),
  admission: NodeAdmissionSchema,
  agentSocket: UnixSocketPathSchema.default(paths.agentSocket),
});

export const NodeConfigSchema = NodeConfigBaseSchema.extend({
  /** Every lane authenticates independently and stays connected. One source of truth: there is no
   *  second shape for "which broker", because a second shape is a second thing to keep true. */
  brokers: z.array(BrokerEndpointSchema).min(1).max(MAX_NODE_BROKERS),
})
  .strict()
  .superRefine((config, ctx) => {
    const ids = new Set(config.brokers.map((broker) => broker.id));
    const urls = new Set(config.brokers.map((broker) => broker.url));
    if (ids.size !== config.brokers.length)
      ctx.addIssue({
        code: 'custom',
        path: ['brokers'],
        message: 'broker lane ids must be unique',
      });
    if (urls.size !== config.brokers.length)
      ctx.addIssue({
        code: 'custom',
        path: ['brokers'],
        message: 'broker endpoint urls must be unique',
      });
  });

export type NodeConfig = z.infer<typeof NodeConfigSchema>;
