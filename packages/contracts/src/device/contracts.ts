/**
 * A device: a phone or a tablet that a node's person lets in, with an Ed25519 identity key of its
 * own and an independent per-broker session token.
 *
 * It is not a node. It serves nothing, it is not in the roster, it is told nothing of the fleet, and
 * it calls only the machines its invitation names. One machine invites across all its brokers; each
 * of the other machines agrees by the declarations of its own services (`devices`), which also decide
 * what a device may do there. So a device reaches a machine that is on while the one that invited it
 * is off, and keeps working when one of its brokers dies.
 */

import { z } from 'zod';
import { NodeIdSchema } from '../protocol/identity.ts';
import { lazySchema } from '../protocol/lazy-schema.ts';

/** Devices that may call one node, open invitations included, at a time. */
export const MAX_DEVICES_PER_NODE = 32;
/** Machines one device may call: those of one person, not a fleet. */
export const MAX_NODES_PER_DEVICE = 16;
/** Devices one broker keeps: it sizes the admission keys that devices take beside the roster. */
export const MAX_DEVICES = 256;
/** Distinct permission names one device may hold when restricted at invite time. */
export const MAX_DEVICE_PERMISSIONS = 32;
/**
 * How long an invitation may be redeemed. Long enough to unlock a phone and point it at a screen, and
 * short enough that a photograph of the screen is worth nothing afterwards.
 */
export const DEVICE_INVITATION_TTL_MS = 5 * 60_000;

/**
 * One named permission a device may be restricted to at invite time (for example `read`, `write`, or
 * a custom name declared by a service in its `devices` scopes).
 */
export const DevicePermissionSchema = lazySchema(() =>
  z
    .string()
    .min(1)
    .max(64)
    .regex(/^[a-z0-9][a-z0-9._-]*$/, 'a device permission is a lowercase identifier'),
);
export type DevicePermission = z.infer<typeof DevicePermissionSchema>;

/** Optional non-empty permission set selected when inviting a device; absent means unrestricted. */
export const DevicePermissionsSchema = lazySchema(() =>
  z
    .array(DevicePermissionSchema)
    .min(1)
    .max(MAX_DEVICE_PERMISSIONS)
    .refine(
      (permissions) => new Set(permissions).size === permissions.length,
      'a device permission is named twice',
    ),
);
export type DevicePermissions = z.infer<typeof DevicePermissionsSchema>;

/** What the person calls the device; shown in the list from which it is revoked. */
export const DeviceNameSchema = lazySchema(() =>
  z
    .string()
    .trim()
    .min(1)
    .max(64)
    .regex(/^[^\p{Cc}]*$/u, 'a device name holds no control characters'),
);

/** 128 random bits in base64url: read from a screen by a camera and never typed. */
const DevicePairingCodeSchema = lazySchema(() => z.string().regex(/^[A-Za-z0-9_-]{22}$/));

/** Shared identifier of an invitation across the brokers that answered it (80 random bits, hex). */
export const DeviceInvitationIdSchema = lazySchema(() =>
  z.string().regex(/^invite-[0-9a-f]{20}$/),
);
export type DeviceInvitationId = z.infer<typeof DeviceInvitationIdSchema>;

/** 32-byte raw Ed25519 public key in unpadded base64url (43 characters). */
const DevicePublicKeySchema = lazySchema(() => z.string().regex(/^[A-Za-z0-9_-]{43}$/));

/** 64-byte raw Ed25519 signature in unpadded base64url (86 characters). */
const DevicePairingSignatureSchema = lazySchema(() =>
  z.string().regex(/^[A-Za-z0-9_-]{86}$/),
);

/**
 * Canonical UTF-8 payload signed by a device's Ed25519 private key when redeeming an invitation.
 * Each broker issues its own random `code`, so a signature produced for one broker cannot be
 * replayed on another.
 */
export function devicePairingSigningPayload(code: string, device: string): string {
  return `stitchwire-device-pair:v2\n${code}\n${device}`;
}

/**
 * What makes a handshake a device's. `pairing` redeems a v2 invitation: the device proves ownership
 * of the Ed25519 key from which its `nodeId` (`device-<20 hex>`) is derived by signing the broker's
 * one-time code and device id. The `token` beside it is the independent per-broker secret the device
 * generated for itself; the broker keeps only its digest. Already-paired devices (including legacy
 * v1 devices) reconnect with `device: {}` (no `pairing`).
 */
export const DeviceHandshakeSchema = lazySchema(() =>
  z.strictObject({
    pairing: z
      .strictObject({
        code: DevicePairingCodeSchema,
        name: DeviceNameSchema,
        publicKey: DevicePublicKeySchema,
        signature: DevicePairingSignatureSchema,
      })
      .optional(),
  }),
);
export type DeviceHandshake = z.infer<typeof DeviceHandshakeSchema>;

/**
 * Why a device was turned away. It is told, unlike a node: a person holds it, and "pair again",
 * "update the application" and "try later" are three different things to do.
 *
 *   unknown-device    no such key here: it was revoked, or never paired with this broker
 *   pairing-refused   the invitation expired, was used by another device, or failed key/signature check
 *   protocol          this build of the client speaks no version this broker speaks
 *   unavailable       the broker cannot read or write its list of devices now
 */
export const DeviceRefusalReasonSchema = lazySchema(() =>
  z.enum(['unknown-device', 'pairing-refused', 'protocol', 'unavailable']),
);
export type DeviceRefusalReason = z.infer<typeof DeviceRefusalReasonSchema>;
export const DeviceRefusedSchema = lazySchema(() =>
  z.strictObject({ reason: DeviceRefusalReasonSchema }),
);

// Answers skip a field they do not know: a node may be older than the broker it asks.
const refused = lazySchema(() =>
  z.object({
    status: z.literal('refused'),
    detail: z.string().max(512),
  }),
);

/** The machines a device may call, each named once. */
export const DeviceNodesSchema = lazySchema(() =>
  z
    .array(NodeIdSchema)
    .min(1)
    .max(MAX_NODES_PER_DEVICE)
    .refine((nodes) => new Set(nodes).size === nodes.length, 'a node is named twice'),
);

/**
 * A node → its broker. The inviting node is one of `nodes` so it can list and revoke.
 * - `invitation` lets one node stamp the same invitation id across every broker it invites on.
 * - `forDevice` locks the invitation to one existing device id (adding another broker without QR).
 * - `pairedAt` preserves the device's original pairing timestamp when adding another broker.
 */
export const DeviceInviteSchema = lazySchema(() =>
  z.strictObject({
    nodes: DeviceNodesSchema,
    invitation: DeviceInvitationIdSchema.optional(),
    forDevice: NodeIdSchema.optional(),
    pairedAt: z.iso.datetime().optional(),
    /** Optional permission set restricting what this device may invoke; absent means unrestricted. */
    permissions: DevicePermissionsSchema.optional(),
  }),
);
export type DeviceInvite = z.infer<typeof DeviceInviteSchema>;

/** Broker → the inviting node. The code is said once, here; the broker keeps its digest. */
export const DeviceInviteAckSchema = lazySchema(() =>
  z.discriminatedUnion('status', [
    z.object({
      status: z.literal('invited'),
      /** Present on v2 brokers; absent on legacy v1 brokers (which cannot form a v2 link). */
      invitation: DeviceInvitationIdSchema.optional(),
      /** Legacy v1 brokers returned a broker-chosen device id; absent on v2 brokers. */
      device: NodeIdSchema.optional(),
      code: DevicePairingCodeSchema,
      expiresAt: z.iso.datetime(),
      /**
       * Where the broker itself listens for other machines, for a node that reaches it on loopback and
       * so knows no address a phone could dial. Empty when it listens on loopback only.
       */
      listens: z.array(z.url().max(2_048)).max(32),
    }),
    refused,
  ]),
);
export type DeviceInviteAck = z.infer<typeof DeviceInviteAckSchema>;

const DeviceRowSchema = lazySchema(() =>
  z.object({
    device: NodeIdSchema,
    name: DeviceNameSchema,
    /** Every machine it may call; any of them may revoke it. */
    nodes: DeviceNodesSchema,
    pairedAt: z.iso.datetime(),
    connected: z.boolean(),
    /** Last observed connection or activity timestamp on this broker; null if never recorded. */
    lastSeenAt: z.iso.datetime().nullable().optional(),
    /** Permission set restricting this device on this broker; null when unrestricted. */
    permissions: DevicePermissionsSchema.nullable().optional(),
    /** Invitation id through which this device paired on this broker (absent for pre-v2 devices). */
    invitation: DeviceInvitationIdSchema.optional(),
  }),
);

/** Broker → a node: the devices that may call that node, and no others. */
export const DeviceListAckSchema = lazySchema(() =>
  z.discriminatedUnion('status', [
    z.object({
      status: z.literal('read'),
      devices: z.array(DeviceRowSchema).max(MAX_DEVICES_PER_NODE),
    }),
    refused,
  ]),
);
export type DeviceListAck = z.infer<typeof DeviceListAckSchema>;

export const DeviceRevokeSchema = lazySchema(() =>
  z.strictObject({ device: NodeIdSchema }),
);

/** `unknown` is also the answer about a device that may not call the asking node. */
export const DeviceRevokeAckSchema = lazySchema(() =>
  z.discriminatedUnion('status', [
    z.object({ status: z.literal('revoked') }),
    z.object({ status: z.literal('unknown') }),
    refused,
  ]),
);
export type DeviceRevokeAck = z.infer<typeof DeviceRevokeAckSchema>;

/** The text of the QR code is this prefix and the JSON of `DevicePairingLinkSchema` in base64url. */
export const DEVICE_PAIRING_LINK_PREFIX = 'stitchwire-pair:';

/**
 * Everything a device needs to pair across one or more brokers (link version 2).
 *
 * Unlike v1, no broker names the device id: the device derives `device-<20 hex>` from its own
 * Ed25519 public key and proves ownership of that key to every broker listed here. Old clients
 * reject `v: 2` as "link is newer"; new clients reject `v: 1` as "update the machine".
 */
export const DevicePairingLinkSchema = lazySchema(() =>
  z.object({
    v: z.literal(2),
    /**
     * The brokers that let the device in, the likelier first (up to four). Each issued its own
     * random pairing code so a signature for one broker cannot be replayed on another.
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
          code: DevicePairingCodeSchema,
        }),
      )
      .min(1)
      .max(4),
    /** The machines the device may call, the inviting one first. */
    nodes: DeviceNodesSchema,
    expiresAt: z.iso.datetime(),
  }),
);
export type DevicePairingLink = z.infer<typeof DevicePairingLinkSchema>;
