import { z } from 'zod';
import {
  DEVICE_PAIRING_LINK_PREFIX,
  DeviceInvitationIdSchema,
  DeviceNameSchema,
  DeviceNodesSchema,
  DevicePermissionsSchema,
  MAX_DEVICES_PER_NODE,
} from '../device/contracts.ts';
import { NodeIdSchema, SLUG_PATTERN } from '../protocol/identity.ts';
import { lazySchema } from '../protocol/lazy-schema.ts';

/*
 * The devices of this machine, asked of the local agent: it invites, lists and revokes across all
 * its broker lanes (or one named lane). Requests are strict; answers skip a field they do not know,
 * so that an application may be older than the agent it asks.
 */

const LaneIdSchema = lazySchema(() => z.string().regex(SLUG_PATTERN));
/** A machine has a handful of brokers; the bound only keeps the answer finite. */
const MAX_LANES = 64;

/**
 *   unknown-lane   this node's configuration names no such broker
 *   offline        the lane is not connected
 *   refused        the broker refused, and `detail` says why
 *   failed         no answer in time: the broker is older than devices, or did not manage it
 *   unreachable    invited, but no address of the broker can be reached from another machine
 */
export const LocalDeviceUnavailableReasonSchema = lazySchema(() =>
  z.enum(['unknown-lane', 'offline', 'refused', 'failed', 'unreachable']),
);
export type LocalDeviceUnavailableReason = z.infer<
  typeof LocalDeviceUnavailableReasonSchema
>;

/** A lane that did not answer or refused is named beside the ones that succeeded, never left out. */
export const UnansweredLaneSchema = lazySchema(() =>
  z.object({
    lane: LaneIdSchema,
    reason: LocalDeviceUnavailableReasonSchema,
    detail: z.string().max(512).nullable(),
  }),
);
export type UnansweredLane = z.infer<typeof UnansweredLaneSchema>;

export const LocalDeviceInviteRequestSchema = lazySchema(() =>
  z.strictObject({
    /** Ask only this broker; absent, ask every broker of this node (up to four go into the link). */
    lane: LaneIdSchema.optional(),
    /** The address the device should dial, where neither the lane nor the broker knows it. */
    url: z
      .url({ protocol: /^https?$/ })
      .max(2_048)
      .optional(),
    /**
     * The other machines the device may call, beside this one, which it always may. Each has to be a node
     * of the broker inside its trust boundary, and answers a device only in the services whose
     * declarations admit devices.
     */
    nodes: DeviceNodesSchema.optional(),
    /**
     * Bind the invitation to one already-paired device id (used to grant access to an additional
     * broker without scanning a QR code again). Another device is refused when redeeming this link.
     */
    forDevice: NodeIdSchema.optional(),
    /**
     * Explicit original `pairedAt` timestamp to preserve when adding another broker for `forDevice`.
     * When omitted alongside `forDevice`, the agent reads the earliest `pairedAt` from a living
     * broker that already knows `forDevice`.
     */
    pairedAt: z.iso.datetime().optional(),
    /**
     * Optional permission set restricting what this device may invoke on services (for example
     * `['read']`). Pass `null` to request unrestricted access explicitly. When omitted on a new
     * device, access is unrestricted; when omitted alongside `forDevice`, permissions are
     * inherited from a connected broker that already holds `forDevice` and refused if none answers.
     */
    permissions: DevicePermissionsSchema.nullable().optional(),
  }),
);
export type LocalDeviceInviteRequest = z.infer<typeof LocalDeviceInviteRequestSchema>;

export const LocalDeviceInviteSchema = lazySchema(() =>
  z.discriminatedUnion('status', [
    z.object({
      status: z.literal('invited'),
      /** Shared invitation id recorded on every broker included in `link`. */
      invitation: DeviceInvitationIdSchema,
      /** Lanes included in `link`, in the order they appear in the link (1..4). */
      lanes: z.array(LaneIdSchema).min(1).max(4),
      /** Lanes that did not answer, refused, or had no reachable address. */
      unanswered: z.array(UnansweredLaneSchema).max(MAX_LANES),
      /** Present when this invitation is restricted to one existing device (`forDevice`). */
      forDevice: NodeIdSchema.optional(),
      /** What the QR code (or `add(link:)`) says. A credential until used or expired: never log it. */
      link: z.string().startsWith(DEVICE_PAIRING_LINK_PREFIX).max(8_192),
      expiresAt: z.iso.datetime(),
    }),
    z.object({
      status: z.literal('unavailable'),
      unanswered: z.array(UnansweredLaneSchema).min(1).max(MAX_LANES),
    }),
  ]),
);
export type LocalDeviceInvite = z.infer<typeof LocalDeviceInviteSchema>;

/**
 * Every lane is asked, and one that does not answer is waited for until its deadline. A caller that
 * wants only one broker names that lane and waits for no other.
 */
export const LocalDeviceListRequestSchema = lazySchema(() =>
  z.strictObject({ lane: LaneIdSchema.optional() }),
);
export type LocalDeviceListRequest = z.infer<typeof LocalDeviceListRequestSchema>;

/** Per-broker state of one device across the brokers that answered `device:list`. */
export const LocalDeviceBrokerStateSchema = lazySchema(() =>
  z.object({
    lane: LaneIdSchema,
    paired: z.boolean(),
    connected: z.boolean(),
    pairedAt: z.iso.datetime().nullable(),
    /** Last observed connection or activity timestamp on this broker; null if never recorded. */
    lastSeenAt: z.iso.datetime().nullable().optional(),
    /** Permission set on this broker; null when unrestricted or not paired on this broker. */
    permissions: DevicePermissionsSchema.nullable().optional(),
    invitation: DeviceInvitationIdSchema.optional(),
  }),
);
export type LocalDeviceBrokerState = z.infer<typeof LocalDeviceBrokerStateSchema>;

/** One merged row per device across all answering brokers. */
export const LocalDeviceRowSchema = lazySchema(() =>
  z.object({
    device: NodeIdSchema,
    name: DeviceNameSchema,
    /** Union of machines this device may call across answering brokers. */
    nodes: DeviceNodesSchema,
    /** Earliest `pairedAt` across all brokers that know this device. */
    pairedAt: z.iso.datetime(),
    /** True when connected on at least one answering broker. */
    connected: z.boolean(),
    /** Latest `lastSeenAt` observed across all answering brokers, or null when never recorded. */
    lastSeenAt: z.iso.datetime().nullable().optional(),
    /**
     * Effective permission set across answering brokers: null when unrestricted on at least one
     * answering broker, otherwise the sorted union of declared permissions.
     */
    permissions: DevicePermissionsSchema.nullable().optional(),
    /** Distinct invitation id(s) through which this device paired on v2 brokers. */
    invitations: z.array(DeviceInvitationIdSchema).max(MAX_LANES),
    /** Per-broker presence (`paired`, `connected`, `lastSeenAt`, `permissions`) for every answering broker. */
    brokers: z.array(LocalDeviceBrokerStateSchema).max(MAX_LANES),
  }),
);
export type LocalDeviceRow = z.infer<typeof LocalDeviceRowSchema>;

export const LocalDeviceListSchema = lazySchema(() =>
  z.object({
    devices: z.array(LocalDeviceRowSchema).max(MAX_LANES * MAX_DEVICES_PER_NODE),
    unanswered: z.array(UnansweredLaneSchema).max(MAX_LANES),
  }),
);
export type LocalDeviceList = z.infer<typeof LocalDeviceListSchema>;

export const LocalDeviceRevokeRequestSchema = lazySchema(() =>
  z.strictObject({
    device: NodeIdSchema,
    lane: LaneIdSchema.optional(),
  }),
);
export type LocalDeviceRevokeRequest = z.infer<typeof LocalDeviceRevokeRequestSchema>;

/**
 * `revoked` reports every broker that revoked the device immediately (`revoked`) and every silent
 * broker queued locally for automatic revocation on reconnect (`pending`). While `pending` is
 * non-empty, this node also rejects incoming calls and streams from the device locally across every
 * broker. `unknown` is answered only when every asked broker answered and none knew the device.
 */
export const LocalDeviceRevokeSchema = lazySchema(() =>
  z.discriminatedUnion('status', [
    z.object({
      status: z.literal('revoked'),
      revoked: z.array(LaneIdSchema).max(MAX_LANES),
      pending: z.array(UnansweredLaneSchema).max(MAX_LANES),
    }),
    z.object({ status: z.literal('unknown') }),
    z.object({
      status: z.literal('unavailable'),
      unanswered: z.array(UnansweredLaneSchema).min(1).max(MAX_LANES),
    }),
  ]),
);
export type LocalDeviceRevoke = z.infer<typeof LocalDeviceRevokeSchema>;
