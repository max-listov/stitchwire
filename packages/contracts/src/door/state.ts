import { z } from 'zod';
import { FleetBundleCopySchema, FleetConfigStateSchema } from '../fleet/status.ts';
import { MAX_NODES } from '../protocol/bounds.ts';
import { TopicNameSchema } from '../protocol/event.ts';
import { NodeIdSchema } from '../protocol/identity.ts';
import { lazySchema } from '../protocol/lazy-schema.ts';
import { PresenceSchema } from '../protocol/presence.ts';
import { LocalVersionSchema } from './common.ts';
import {
  AdmissionStatusSchema,
  AllowedCommandStatusSchema,
  DeviceRevocationStatusSchema,
  EventNamespacesStatusSchema,
  LaneFailureSchema,
  LanePresenceStateSchema,
  ServicesStatusSchema,
  StreamProfileStatusSchema,
  TopicDeclarationsStatusSchema,
} from './status.ts';

/**
 * Push-based local door state snapshot (`POST /wire/state`, `client.followState()`).
 *
 * Each frame is a complete, self-contained state snapshot emitted on open and whenever the agent's
 * state actually changes — driven strictly by agent events (lane connections, `node:presence`,
 * configuration reloads, broker declaration answers, fleet bundle updates), with zero polling.
 *
 * Volatile counters and observation timestamps (`activeSubscriptions`, `pendingPublishes`,
 * `observedAt`, audit journals, `checkedAt`, `syncedAt`) are deliberately excluded so an idle node
 * emits zero frames even while RPC calls and event subscriptions run.
 */

export const LocalStateRequestSchema = lazySchema(() => z.strictObject({}));

export const LocalStateLaneSchema = lazySchema(() =>
  z
    .object({
      id: z.string(),
      url: z.string(),
      connected: z.boolean(),
      serves: z.boolean(),
      nodesVisible: z.number().int().min(0),
      presence: LanePresenceStateSchema,
      lastFailure: LaneFailureSchema.nullable(),
    })
    .strict(),
);
export type LocalStateLane = z.infer<typeof LocalStateLaneSchema>;

/** One visible node merged across broker lanes, plus which broker lanes currently see it online. */
export const LocalStateNodeSchema = lazySchema(() =>
  PresenceSchema.extend({
    lanes: z.array(z.string()),
  }).strict(),
);
export type LocalStateNode = z.infer<typeof LocalStateNodeSchema>;

export const LocalStateEventsSchema = lazySchema(() =>
  z
    .object({
      publish: z.array(TopicNameSchema),
      subscribe: z.array(TopicNameSchema),
      namespaces: EventNamespacesStatusSchema,
      declarations: TopicDeclarationsStatusSchema,
    })
    .strict(),
);

export const LocalStateBundleLaneSchema = lazySchema(() =>
  z
    .object({
      lane: z.string(),
      serial: z.number().int().positive().nullable(),
      detail: z.string().nullable(),
    })
    .strict(),
);

export const LocalStateBundleSchema = lazySchema(() =>
  z
    .object({
      copy: FleetBundleCopySchema,
      serial: z.number().int().positive().nullable(),
      issuedAt: z.iso.datetime().nullable(),
      signer: z.string().nullable(),
      config: FleetConfigStateSchema,
      detail: z.string().nullable(),
      lanes: z.array(LocalStateBundleLaneSchema),
    })
    .strict(),
);

export const LocalStateSnapshotSchema = lazySchema(() =>
  z
    .object({
      /** Local door API version, carried in every frame so consumers verify compatibility. */
      v: LocalVersionSchema,
      nodeId: NodeIdSchema,
      version: z.string(),
      serves: z.boolean(),
      connected: z.boolean(),
      lanes: z.array(LocalStateLaneSchema),
      nodes: z.array(LocalStateNodeSchema).max(MAX_NODES),
      allow: z.array(AllowedCommandStatusSchema),
      streams: z.array(StreamProfileStatusSchema),
      events: LocalStateEventsSchema,
      services: ServicesStatusSchema,
      bundle: LocalStateBundleSchema,
      admission: AdmissionStatusSchema,
      devices: DeviceRevocationStatusSchema.optional(),
    })
    .strict(),
);
export type LocalStateSnapshot = z.infer<typeof LocalStateSnapshotSchema>;

export const LocalStateEndSchema = lazySchema(() =>
  z
    .object({
      v: LocalVersionSchema,
      kind: z.literal('end'),
      reason: z.enum(['shutdown']),
    })
    .strict(),
);

export const LocalStateFrameSchema = lazySchema(() =>
  z.discriminatedUnion('kind', [
    z
      .object({
        v: LocalVersionSchema,
        kind: z.literal('state'),
        state: LocalStateSnapshotSchema,
      })
      .strict(),
    LocalStateEndSchema,
  ]),
);
export type LocalStateFrame = z.infer<typeof LocalStateFrameSchema>;
