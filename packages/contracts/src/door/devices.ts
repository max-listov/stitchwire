import { z } from 'zod';
import {
  DEVICE_PAIRING_LINK_PREFIX,
  DeviceNodesSchema,
  DeviceRowSchema,
  MAX_DEVICES_PER_NODE,
} from '../device/contracts.ts';
import { NodeIdSchema, SLUG_PATTERN } from '../protocol/identity.ts';

/*
 * The devices of this machine, asked of the local agent: it invites, lists and revokes over its own
 * lane to a broker. A device belongs to the broker that paired it, so each answer names the lane.
 * Requests are strict; answers skip a field they do not know, so that an application may be older than
 * the agent it asks.
 */

const LaneIdSchema = z.string().regex(SLUG_PATTERN);
/** A machine has a handful of brokers; the bound only keeps the answer finite. */
const MAX_LANES = 64;

/**
 *   unknown-lane   this node's configuration names no such broker
 *   offline        the lane is not connected
 *   refused        the broker refused, and `detail` says why
 *   failed         no answer in time: the broker is older than devices, or did not manage it
 *   unreachable    invited, but no address of the broker can be reached from another machine
 */
export const LocalDeviceUnavailableReasonSchema = z.enum([
  'unknown-lane',
  'offline',
  'refused',
  'failed',
  'unreachable',
]);
export type LocalDeviceUnavailableReason = z.infer<
  typeof LocalDeviceUnavailableReasonSchema
>;

const unavailable = {
  reason: LocalDeviceUnavailableReasonSchema,
  detail: z.string().max(512).nullable(),
};

export const LocalDeviceInviteRequestSchema = z.strictObject({
  /** Which broker the device will connect to; absent, the first connected one. */
  lane: LaneIdSchema.optional(),
  /** The address the device should dial, where neither the lane nor the broker knows it. */
  url: z
    .url({ protocol: /^https?$/ })
    .max(2_048)
    .optional(),
  /**
   * The other machines the device may call, beside this one, which it always may. Each has to be a node
   * of the same broker inside its trust boundary, and answers a device only in the services whose
   * declarations admit devices.
   */
  nodes: DeviceNodesSchema.optional(),
});
export type LocalDeviceInviteRequest = z.infer<typeof LocalDeviceInviteRequestSchema>;

export const LocalDeviceInviteSchema = z.discriminatedUnion('status', [
  z.object({
    status: z.literal('invited'),
    lane: LaneIdSchema,
    device: NodeIdSchema,
    /** What the QR code says. It is a credential until it is used or expires: show it, do not log it. */
    link: z.string().startsWith(DEVICE_PAIRING_LINK_PREFIX).max(8_192),
    expiresAt: z.iso.datetime(),
  }),
  z.object({
    status: z.literal('unavailable'),
    lane: LaneIdSchema.nullable(),
    ...unavailable,
  }),
]);
export type LocalDeviceInvite = z.infer<typeof LocalDeviceInviteSchema>;

/**
 * Every lane is asked, and one that does not answer is waited for until its deadline. A caller that
 * knows which broker its devices belong to names that lane and waits for no other.
 */
const ofOneLane = { lane: LaneIdSchema.optional() };

export const LocalDeviceListRequestSchema = z.strictObject(ofOneLane);
export type LocalDeviceListRequest = z.infer<typeof LocalDeviceListRequestSchema>;

/** A lane that did not answer is named beside the devices of those that did, never left out. */
const UnansweredLaneSchema = z.object({ lane: LaneIdSchema, ...unavailable });

export const LocalDeviceListSchema = z.object({
  devices: z
    .array(DeviceRowSchema.extend({ lane: LaneIdSchema }))
    .max(MAX_LANES * MAX_DEVICES_PER_NODE),
  unanswered: z.array(UnansweredLaneSchema).max(MAX_LANES),
});
export type LocalDeviceList = z.infer<typeof LocalDeviceListSchema>;

export const LocalDeviceRevokeRequestSchema = z.strictObject({
  device: NodeIdSchema,
  ...ofOneLane,
});
export type LocalDeviceRevokeRequest = z.infer<typeof LocalDeviceRevokeRequestSchema>;

/** `unknown` is said only when every broker that was asked answered; otherwise the unanswered ones are named. */
export const LocalDeviceRevokeSchema = z.discriminatedUnion('status', [
  z.object({ status: z.literal('revoked'), lane: LaneIdSchema }),
  z.object({ status: z.literal('unknown') }),
  z.object({
    status: z.literal('unavailable'),
    unanswered: z.array(UnansweredLaneSchema).min(1).max(MAX_LANES),
  }),
]);
export type LocalDeviceRevoke = z.infer<typeof LocalDeviceRevokeSchema>;
