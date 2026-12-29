/**
 * A device: a phone or a tablet that a node's person lets in, with a key of its own.
 *
 * It is not a node. It serves nothing, it is not in the roster, it is told nothing of the fleet, and
 * it calls only the machines its invitation names. One machine invites; each of the others agrees by
 * the declarations of its own services (`devices`), which also decide what a device may do there. So a
 * device reaches a machine that is on while the one that invited it is off.
 */

import { z } from 'zod';
import { NodeIdSchema } from '../protocol/identity.ts';

/** Devices that may call one node, open invitations included, at a time. */
export const MAX_DEVICES_PER_NODE = 32;
/** Machines one device may call: those of one person, not a fleet. */
export const MAX_NODES_PER_DEVICE = 16;
/** Devices one broker keeps: it sizes the admission keys that devices take beside the roster. */
export const MAX_DEVICES = 256;
/**
 * How long an invitation may be redeemed. Long enough to unlock a phone and point it at a screen, and
 * short enough that a photograph of the screen is worth nothing afterwards.
 */
export const DEVICE_INVITATION_TTL_MS = 5 * 60_000;

/** What the person calls the device; shown in the list from which it is revoked. */
export const DeviceNameSchema = z
  .string()
  .trim()
  .min(1)
  .max(64)
  .regex(/^[^\p{Cc}]*$/u, 'a device name holds no control characters');

/** 128 random bits in base64url: read from a screen by a camera and never typed. */
const DevicePairingCodeSchema = z.string().regex(/^[A-Za-z0-9_-]{22}$/);

/**
 * What makes a handshake a device's. `pairing` redeems an invitation: the token beside it is the one
 * the device made for itself, and the broker keeps its digest from then on.
 */
export const DeviceHandshakeSchema = z.strictObject({
  pairing: z
    .strictObject({ code: DevicePairingCodeSchema, name: DeviceNameSchema })
    .optional(),
});
export type DeviceHandshake = z.infer<typeof DeviceHandshakeSchema>;

/**
 * Why a device was turned away. It is told, unlike a node: a person holds it, and "pair again",
 * "update the application" and "try later" are three different things to do.
 *
 *   unknown-device    no such key here: it was revoked, or never paired with this broker
 *   pairing-refused   the invitation expired, was used by another device, or never existed
 *   protocol          this build of the client speaks no version this broker speaks
 *   unavailable       the broker cannot read or write its list of devices now
 */
export const DeviceRefusalReasonSchema = z.enum([
  'unknown-device',
  'pairing-refused',
  'protocol',
  'unavailable',
]);
export type DeviceRefusalReason = z.infer<typeof DeviceRefusalReasonSchema>;
export const DeviceRefusedSchema = z.strictObject({ reason: DeviceRefusalReasonSchema });

// Answers skip a field they do not know: a node may be older than the broker it asks.
const refused = z.object({
  status: z.literal('refused'),
  detail: z.string().max(512),
});

/** The machines a device may call, each named once. */
export const DeviceNodesSchema = z
  .array(NodeIdSchema)
  .min(1)
  .max(MAX_NODES_PER_DEVICE)
  .refine((nodes) => new Set(nodes).size === nodes.length, 'a node is named twice');

/** A node → its broker. The inviting node is one of them: it has to be able to list and to revoke. */
export const DeviceInviteSchema = z.strictObject({ nodes: DeviceNodesSchema });

/** Broker → the inviting node. The code is said once, here; the broker keeps its digest. */
export const DeviceInviteAckSchema = z.discriminatedUnion('status', [
  z.object({
    status: z.literal('invited'),
    device: NodeIdSchema,
    code: DevicePairingCodeSchema,
    expiresAt: z.iso.datetime(),
    /**
     * Where the broker itself listens for other machines, for a node that reaches it on loopback and
     * so knows no address a phone could dial. Empty when it listens on loopback only.
     */
    listens: z.array(z.url().max(2_048)).max(32),
  }),
  refused,
]);
export type DeviceInviteAck = z.infer<typeof DeviceInviteAckSchema>;

export const DeviceRowSchema = z.object({
  device: NodeIdSchema,
  name: DeviceNameSchema,
  /** Every machine it may call; any of them may revoke it. */
  nodes: DeviceNodesSchema,
  pairedAt: z.iso.datetime(),
  connected: z.boolean(),
});

/** Broker → a node: the devices that may call that node, and no others. */
export const DeviceListAckSchema = z.discriminatedUnion('status', [
  z.object({
    status: z.literal('read'),
    devices: z.array(DeviceRowSchema).max(MAX_DEVICES_PER_NODE),
  }),
  refused,
]);
export type DeviceListAck = z.infer<typeof DeviceListAckSchema>;

export const DeviceRevokeSchema = z.strictObject({ device: NodeIdSchema });

/** `unknown` is also the answer about a device that may not call the asking node. */
export const DeviceRevokeAckSchema = z.discriminatedUnion('status', [
  z.object({ status: z.literal('revoked') }),
  z.object({ status: z.literal('unknown') }),
  refused,
]);
export type DeviceRevokeAck = z.infer<typeof DeviceRevokeAckSchema>;

/** The text of the QR code is this prefix and the JSON of `DevicePairingLinkSchema` in base64url. */
export const DEVICE_PAIRING_LINK_PREFIX = 'stitchwire-pair:';

/**
 * Everything a device needs to connect for the first time. Read by clients older and newer than the
 * node that wrote it: a reader skips a field it does not know, and `v` changes only when an older
 * reader could not connect by what it does know.
 */
export const DevicePairingLinkSchema = z.object({
  v: z.literal(1),
  /**
   * The brokers that let the device in, the likelier first. Each keeps its own devices, so each gave a
   * device id and a code of its own.
   */
  brokers: z
    .array(
      z.object({
        /** Addresses of this one broker, the likelier first. */
        urls: z.array(z.url().max(2_048)).min(1).max(32),
        /** SHA-256 of its own certificate (DER, lowercase hex); absent for one with a public name. */
        certificateSha256: z
          .string()
          .regex(/^[0-9a-f]{64}$/)
          .optional(),
        device: NodeIdSchema,
        code: DevicePairingCodeSchema,
      }),
    )
    .min(1)
    .max(4),
  /** The machines the device may call, the inviting one first. */
  nodes: DeviceNodesSchema,
  expiresAt: z.iso.datetime(),
});
export type DevicePairingLink = z.infer<typeof DevicePairingLinkSchema>;
