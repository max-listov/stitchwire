import { randomBytes } from 'node:crypto';
import { dirname, join } from 'node:path';
import { defineOpaqueToken } from 'stitchkit/server';
import {
  DEVICE_INVITATION_TTL_MS,
  type DeviceHandshake,
  type DeviceInvitationId,
  type DeviceInviteAck,
  type DeviceListAck,
  type DevicePermission,
  type DevicePermissions,
  type DeviceRefusalReason,
  type DeviceRevokeAck,
  MAX_DEVICES,
  MAX_DEVICES_PER_NODE,
  MAX_NODES_PER_DEVICE,
} from '../../../contracts/src/device/contracts.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import type { BrokerConfig } from '../config/broker.ts';
import { wireLogger } from '../logger.ts';
import type { Audit } from './audit.ts';
import {
  deviceIdFromPublicKey,
  listenedAddresses,
  verifyDevicePairingSignature,
} from './device-network.ts';
import {
  DeviceMetadataStore,
  deviceMetadataPath,
  readDeviceFile,
  type StoredDevice,
  writeDeviceFile,
} from './device-store.ts';

export { deviceMetadataPath, listenedAddresses };

/** What a device calls itself with from then on: it draws 32 bytes itself, and only they are let in. */
const DEVICE_KEY = defineOpaqueToken();
/** The code of an invitation: one device, for five minutes, so 16 bytes are enough and the QR is small. */
const PAIRING_CODE = defineOpaqueToken({ use: 'once' });

/**
 * Connections one device may hold. An application and its extensions share one key and connect on
 * their own, and a reconnect overlaps the connection it replaces until the broker notices that one is
 * dead; past this count the oldest is closed, so a device that keeps losing its network cannot hold
 * the admission of the connections it left behind.
 */
const MAX_CONNECTIONS_PER_DEVICE = 4;

/**
 * Minimum interval between disk writes of a device's `lastSeenAt` timestamp in
 * `device-metadata.json`. Keeps `lastSeenAt` fresh in memory on every connect/call/disconnect
 * without rewriting disk on every request; clean broker shutdown also flushes any pending
 * in-memory update once. Never touches `devices.json`.
 */
export const DEVICE_LAST_SEEN_PERSIST_INTERVAL_MS = 5 * 60_000;

interface Invitation {
  id: DeviceInvitationId;
  invitedBy: NodeId;
  nodes: NodeId[];
  codeSha256: string;
  expiresAt: number;
  /** Optional lock to one existing device id when adding another broker without QR. */
  forDevice?: NodeId;
  /** Optional original `pairedAt` timestamp preserved when adding another broker. */
  pairedAt?: string;
  /** Optional permission set copied onto the device when paired. */
  permissions?: DevicePermissions;
}

export interface DeviceInviteOptions {
  invitation?: DeviceInvitationId;
  forDevice?: NodeId;
  pairedAt?: string;
  permissions?: DevicePermissions;
}

export type DeviceAdmission =
  | { ok: true; paired: boolean }
  | { ok: false; reason: DeviceRefusalReason; detail: string };

/** The devices stand beside the journal: both are what this broker wrote, not what it was told. */
export const devicesPath = (config: Pick<BrokerConfig, 'auditPath'>): string =>
  join(dirname(config.auditPath), 'devices.json');

/**
 * The devices of this broker: who may come in, whom each may call, what permissions each holds,
 * when each was last seen, and who is connected now.
 *
 * Pairing and revoking take effect at once and touch neither the configuration nor the signed fleet
 * bundle: letting a phone in is a decision of the person at one machine. On another machine it gives
 * only what the services there open to devices (further narrowed by `permissions` when chosen at
 * invite time). Invitations live in memory only; a restart of the broker voids them.
 */
export class DeviceRegistry {
  private readonly devices = new Map<NodeId, StoredDevice>();
  /** Non-authoritative metadata (`lastSeenAt`, `invitation`) stored in `device-metadata.json`. */
  private readonly metadata: DeviceMetadataStore | null;
  private readonly invitations = new Map<DeviceInvitationId, Invitation>();
  private readonly connections = new Map<NodeId, Map<string, () => void>>();
  /** Why `devices.json` could not be used; while it is set nothing is paired, so nothing overwrites it. */
  private readonly damage: string | null;

  constructor(
    private readonly path: string,
    private readonly audit: Pick<Audit, 'write'>,
    /** Whether a node is on the roster and inside the trust boundary, so that it may have devices. */
    private readonly mayHave: (node: NodeId) => boolean,
    private readonly now: () => number = Date.now,
    lastSeenPersistIntervalMs = DEVICE_LAST_SEEN_PERSIST_INTERVAL_MS,
  ) {
    const loaded = readDeviceFile(path);
    for (const device of loaded.devices) this.devices.set(device.id, device);
    this.damage = loaded.damage;
    if (this.damage !== null) {
      // The fleet does not wait for its phones: the broker runs without them and says so.
      this.metadata = null;
      wireLogger.error('[wire] the list of devices cannot be read; no device connects', {
        path,
        detail: this.damage,
      });
      return;
    }
    this.metadata = new DeviceMetadataStore(
      path,
      loaded.devices,
      loaded.legacyInvitations,
      now,
      lastSeenPersistIntervalMs,
    );
  }

  /** Is this the device it claims to be, or one that redeems an invitation? */
  admit(id: NodeId, token: string, handshake: DeviceHandshake): DeviceAdmission {
    if (this.damage !== null)
      return {
        ok: false,
        reason: 'unavailable',
        detail: 'the list of devices is damaged',
      };
    const { pairing } = handshake;
    const known = this.devices.get(id);
    // Repeated pairing with the same token (after a lost welcome), or normal reconnect of any
    // paired device (including legacy v1 devices stored before key-derived ids).
    if (known !== undefined && DEVICE_KEY.verifyDigest(token, known.tokenSha256))
      // One machine that is left is enough: the one that invited it may be gone for good.
      return known.nodes.some((node) => this.mayHave(node))
        ? { ok: true, paired: false }
        : {
            ok: false,
            reason: 'unknown-device',
            detail: `none of its nodes may have devices here: ${known.nodes.join(', ')}`,
          };
    if (pairing === undefined)
      return {
        ok: false,
        reason: 'unknown-device',
        detail: known === undefined ? 'unknown device' : 'bad device token',
      };
    const derivedId = deviceIdFromPublicKey(pairing.publicKey);
    if (derivedId === null || derivedId !== id)
      return {
        ok: false,
        reason: 'pairing-refused',
        detail: 'device id does not match its public key',
      };
    if (
      !verifyDevicePairingSignature(
        pairing.publicKey,
        pairing.code,
        id,
        pairing.signature,
      )
    )
      return {
        ok: false,
        reason: 'pairing-refused',
        detail: 'invalid device pairing signature',
      };
    const invitation = this.findInvitationByCode(pairing.code);
    if (invitation === undefined || !this.mayHave(invitation.invitedBy))
      return {
        ok: false,
        reason: 'pairing-refused',
        detail:
          known === undefined
            ? 'no open invitation for this code'
            : 'the invitation was used by another key',
      };
    if (invitation.forDevice !== undefined && invitation.forDevice !== id)
      return {
        ok: false,
        reason: 'pairing-refused',
        detail: 'this invitation is restricted to another device',
      };
    if (known !== undefined)
      return {
        ok: false,
        reason: 'pairing-refused',
        detail: 'this device is already paired with another key on this broker',
      };
    // Refused before the invitation is spent: a key of another form would not be let in again.
    if (!DEVICE_KEY.isWellFormed(token))
      return {
        ok: false,
        reason: 'pairing-refused',
        detail: 'the key of a device is 32 random bytes in base64url',
      };
    const nowIso = new Date(this.now()).toISOString();
    const device: StoredDevice = {
      id,
      name: pairing.name,
      invitedBy: invitation.invitedBy,
      nodes: invitation.nodes,
      tokenSha256: DEVICE_KEY.hash(token),
      pairedAt: invitation.pairedAt ?? nowIso,
      ...(invitation.permissions === undefined
        ? {}
        : { permissions: [...invitation.permissions] }),
    };
    this.devices.set(id, device);
    try {
      this.save();
    } catch (error) {
      // Not written is not paired: after a restart the device would be a stranger with a key.
      this.devices.delete(id);
      wireLogger.error('[wire] a device could not be written down', {
        path: this.path,
        error,
      });
      return {
        ok: false,
        reason: 'unavailable',
        detail: 'the list of devices could not be written',
      };
    }
    this.metadata?.recordPaired(id, nowIso, invitation.id);
    this.invitations.delete(invitation.id);
    this.audit.write({
      kind: 'device',
      action: 'paired',
      device: id,
      by: device.invitedBy,
      nodes: device.nodes,
    });
    return { ok: true, paired: true };
  }

  invite(
    by: NodeId,
    others: readonly NodeId[],
    listens: readonly string[],
    options: DeviceInviteOptions = {},
  ): DeviceInviteAck {
    if (this.damage !== null) return this.damaged();
    this.dropExpired();
    const nodes = [...new Set([by, ...others])];
    if (nodes.length > MAX_NODES_PER_DEVICE)
      return {
        status: 'refused',
        detail: `a device calls at most ${MAX_NODES_PER_DEVICE} nodes`,
      };
    // Said now, to the person who invites, and not by every call the phone would make later.
    const stranger = nodes.find((node) => !this.mayHave(node));
    if (stranger !== undefined)
      return {
        status: 'refused',
        detail: `${stranger} is not a node inside the trust boundary of this broker`,
      };
    if (options.forDevice !== undefined && this.devices.has(options.forDevice))
      return {
        status: 'refused',
        detail: `${options.forDevice} is already paired on this broker`,
      };
    const taken = [...this.devices.values(), ...this.invitations.values()];
    const full = nodes.find(
      (node) =>
        taken.filter((item) => item.nodes.includes(node)).length >= MAX_DEVICES_PER_NODE,
    );
    if (full !== undefined)
      return {
        status: 'refused',
        detail: `${full} has ${MAX_DEVICES_PER_NODE} devices and open invitations: revoke one`,
      };
    if (this.devices.size + this.invitations.size >= MAX_DEVICES)
      return { status: 'refused', detail: `this broker keeps ${MAX_DEVICES} devices` };
    const invitation: DeviceInvitationId =
      options.invitation ?? `invite-${randomBytes(10).toString('hex')}`;
    if (this.invitations.has(invitation))
      return { status: 'refused', detail: `invitation ${invitation} is already open` };
    const { raw: code, hash: codeSha256 } = PAIRING_CODE.generate();
    const expiresAt = this.now() + DEVICE_INVITATION_TTL_MS;
    this.invitations.set(invitation, {
      id: invitation,
      invitedBy: by,
      nodes,
      codeSha256,
      expiresAt,
      ...(options.forDevice === undefined ? {} : { forDevice: options.forDevice }),
      ...(options.pairedAt === undefined ? {} : { pairedAt: options.pairedAt }),
      ...(options.permissions === undefined
        ? {}
        : { permissions: [...options.permissions] }),
    });
    this.audit.write({
      kind: 'device',
      action: 'invited',
      device: options.forDevice ?? invitation,
      by,
      nodes,
    });
    return {
      status: 'invited',
      invitation,
      code,
      expiresAt: new Date(expiresAt).toISOString(),
      listens: [...listens],
    };
  }

  list(by: NodeId): DeviceListAck {
    if (this.damage !== null) return this.damaged();
    return {
      status: 'read',
      devices: [...this.devices.values()]
        .filter((device) => device.nodes.includes(by))
        .map(({ id, name, nodes, pairedAt, permissions }) => {
          const meta = this.metadata?.get(id);
          return {
            device: id,
            name,
            nodes,
            pairedAt,
            connected: this.connections.has(id),
            lastSeenAt: meta?.lastSeenAt ?? null,
            permissions: permissions === undefined ? null : [...permissions],
            ...(meta?.invitation === undefined ? {} : { invitation: meta.invitation }),
          };
        }),
    };
  }

  /**
   * Closes what the device holds now; its key is refused from the next handshake on. Any machine the
   * device may call may do it: a phone is lost on a day when the one that invited it is off.
   * Also withdraws an open invitation when passed its `invitation` id.
   */
  revoke(by: NodeId, id: NodeId): DeviceRevokeAck {
    if (this.damage !== null) return this.damaged();
    this.dropExpired();
    // An invitation not yet used is withdrawn by the same act: its code is on somebody's screen.
    let invited = false;
    const byInvitation = this.invitations.get(id);
    if (byInvitation?.nodes.includes(by)) {
      this.invitations.delete(id);
      invited = true;
    }
    for (const [invId, inv] of this.invitations) {
      if (inv.forDevice === id && inv.nodes.includes(by)) {
        this.invitations.delete(invId);
        invited = true;
      }
    }
    const device = this.devices.get(id);
    if (device === undefined || !device.nodes.includes(by))
      return { status: invited ? 'revoked' : 'unknown' };
    this.devices.delete(id);
    this.metadata?.delete(id);
    this.audit.write({
      kind: 'device',
      action: 'revoked',
      device: id,
      by,
      nodes: device.nodes,
    });
    let failure: unknown = null;
    try {
      this.save();
    } catch (error) {
      failure = error;
    }
    if (failure === null) this.metadata?.save();
    for (const drop of [...(this.connections.get(id)?.values() ?? [])]) drop();
    if (failure === null) return { status: 'revoked' };
    wireLogger.error('[wire] a revoked device could not be written down', {
      path: this.path,
      error: failure,
    });
    // It is out now, and a restart would let it back in: that is not "revoked".
    return {
      status: 'refused',
      detail:
        'the device is disconnected, but the list of devices could not be written: after a restart of the broker its key would work again',
    };
  }

  attach(id: NodeId, socketId: string, drop: () => void): void {
    const held = this.connections.get(id) ?? new Map<string, () => void>();
    held.set(socketId, drop);
    this.connections.set(id, held);
    this.recordActivity(id);
    const oldest = [...held.entries()].slice(0, -MAX_CONNECTIONS_PER_DEVICE);
    for (const [, dropOldest] of oldest) dropOldest();
  }

  /** Records live device activity in memory and writes `devices.json` only past the persist interval. */
  touch(id: NodeId): void {
    this.recordActivity(id);
  }

  detach(id: NodeId, socketId: string): void {
    const held = this.connections.get(id);
    held?.delete(socketId);
    if (held?.size === 0) this.connections.delete(id);
    this.recordActivity(id);
  }

  /** Persists any throttled in-memory `lastSeenAt` updates once during clean broker shutdown. */
  flush(): void {
    this.metadata?.flush();
  }

  /** The nodes this device may call; undefined for anything that is not a paired device. */
  nodesOf(id: NodeId): readonly NodeId[] | undefined {
    return this.devices.get(id)?.nodes;
  }

  /** The permission set chosen at invite time; undefined when unrestricted or not a paired device. */
  permissionsOf(id: NodeId): readonly DevicePermission[] | undefined {
    return this.devices.get(id)?.permissions;
  }

  private recordActivity(id: NodeId): void {
    if (this.damage !== null || !this.devices.has(id)) return;
    this.metadata?.recordActivity(id);
  }

  private damaged(): { status: 'refused'; detail: string } {
    return {
      status: 'refused',
      detail: `the list of devices of this broker cannot be read: ${this.damage}`.slice(
        0,
        512,
      ),
    };
  }

  private findInvitationByCode(code: string): Invitation | undefined {
    this.dropExpired();
    for (const invitation of this.invitations.values()) {
      if (PAIRING_CODE.verifyDigest(code, invitation.codeSha256)) return invitation;
    }
    return undefined;
  }

  private dropExpired(): void {
    for (const [id, invitation] of this.invitations)
      if (invitation.expiresAt <= this.now()) this.invitations.delete(id);
  }

  private save(): void {
    writeDeviceFile(this.path, this.devices.values());
  }
}
