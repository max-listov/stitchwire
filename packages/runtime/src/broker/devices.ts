import { execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { networkInterfaces } from 'node:os';
import { dirname, join } from 'node:path';
import { readJsonOnce } from 'stitchkit/files';
import { defineOpaqueToken } from 'stitchkit/server';
import { z } from 'zod';
import {
  DEVICE_INVITATION_TTL_MS,
  type DeviceHandshake,
  type DeviceInviteAck,
  type DeviceListAck,
  DeviceNameSchema,
  DeviceNodesSchema,
  type DeviceRefusalReason,
  type DeviceRevokeAck,
  MAX_DEVICES,
  MAX_DEVICES_PER_NODE,
  MAX_NODES_PER_DEVICE,
} from '../../../contracts/src/device/contracts.ts';
import { type NodeId, NodeIdSchema } from '../../../contracts/src/protocol/identity.ts';
import type { BrokerConfig } from '../config/broker.ts';
import { ensureStateDir, MAX_CONFIG_FILE_BYTES } from '../config/io.ts';
import { writePrivateText } from '../config/private-file.ts';
import { wireLogger } from '../logger.ts';
import type { Audit } from './audit.ts';
import { isLoopbackHost } from './handshake.ts';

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

const DeviceFileSchema = z.strictObject({
  version: z.literal(1),
  devices: z
    .array(
      z.strictObject({
        id: NodeIdSchema,
        name: DeviceNameSchema,
        /** The node that invited it, for the journal; it has no more say than the others. */
        invitedBy: NodeIdSchema,
        /** The nodes it may call, and each of them may revoke it. */
        nodes: DeviceNodesSchema,
        tokenSha256: z.string().regex(/^[0-9a-f]{64}$/),
        pairedAt: z.iso.datetime(),
      }),
    )
    .max(MAX_DEVICES),
});
type Device = z.infer<typeof DeviceFileSchema>['devices'][number];

interface Invitation {
  invitedBy: NodeId;
  nodes: NodeId[];
  codeSha256: string;
  expiresAt: number;
}

export type DeviceAdmission =
  | { ok: true; paired: boolean }
  | { ok: false; reason: DeviceRefusalReason; detail: string };

/** The devices stand beside the journal: both are what this broker wrote, not what it was told. */
export const devicesPath = (config: Pick<BrokerConfig, 'auditPath'>): string =>
  join(dirname(config.auditPath), 'devices.json');

/**
 * The name a Mac answers to on its own network. It stays when the router gives the machine another
 * address, so a phone that was paired at home finds it again. Null elsewhere: Linux answers to such a
 * name only with a service of its own.
 */
function bonjourName(): string | null {
  if (process.platform !== 'darwin') return null;
  try {
    // `hostname()` is what the router called the machine; this is what the machine calls itself. The
    // program reads one local setting, and a second only bounds a hang.
    const name = execFileSync('/usr/sbin/scutil', ['--get', 'LocalHostName'], {
      encoding: 'utf8',
      timeout: 1_000,
      stdio: ['ignore', 'pipe', 'ignore'],
    }).trim();
    return /^[A-Za-z0-9-]{1,63}$/.test(name) ? `${name}.local` : null;
  } catch {
    return null;
  }
}

/**
 * Where another machine finds a broker that listens like this; empty when none can. Asked for each
 * invitation, because the addresses of a machine change while its broker runs.
 */
export function listenedAddresses(
  { host, port, tls }: Pick<BrokerConfig, 'host' | 'port' | 'tls'>,
  localName: () => string | null = bonjourName,
): string[] {
  if (isLoopbackHost(host)) return [];
  const everywhere = host === '0.0.0.0' || host === '::';
  const addresses = everywhere
    ? Object.values(networkInterfaces())
        .flatMap((entries) => entries ?? [])
        // A link-local address means nothing without the interface it belongs to.
        .filter(
          ({ internal, address, family }) =>
            !internal &&
            !/^(fe80:|169\.254\.)/i.test(address) &&
            (family === 'IPv4' || host === '::'),
        )
        .sort((left, right) => left.family.localeCompare(right.family))
        .map(({ address }) => address)
    : [host];
  const scheme = tls === undefined ? 'http' : 'https';
  const name = everywhere && addresses.length > 0 ? localName() : null;
  return [...new Set(name === null ? addresses : [name, ...addresses])]
    .slice(0, 32)
    .map((address) =>
      address.includes(':')
        ? `${scheme}://[${address}]:${port}`
        : `${scheme}://${address}:${port}`,
    );
}

/**
 * The devices of this broker: who may come in, whom each may call, and who is connected now.
 *
 * Pairing and revoking take effect at once and touch neither the configuration nor the signed fleet
 * bundle: letting a phone in is a decision of the person at one machine. On another machine it gives
 * only what the services there open to devices. Invitations live in memory only; a restart of the broker voids them.
 */
export class DeviceRegistry {
  private readonly devices = new Map<NodeId, Device>();
  private readonly invitations = new Map<NodeId, Invitation>();
  private readonly connections = new Map<NodeId, Map<string, () => void>>();
  /** Why the file could not be used; while it is set nothing is paired, so nothing overwrites it. */
  private readonly damage: string | null;

  constructor(
    private readonly path: string,
    private readonly audit: Pick<Audit, 'write'>,
    /** Whether a node is on the roster and inside the trust boundary, so that it may have devices. */
    private readonly mayHave: (node: NodeId) => boolean,
    private readonly now: () => number = Date.now,
  ) {
    const reading = readJsonOnce(path, DeviceFileSchema, {
      limit: MAX_CONFIG_FILE_BYTES,
    });
    if (reading.state === 'read')
      for (const device of reading.value.devices) this.devices.set(device.id, device);
    this.damage =
      reading.state === 'read' || reading.state === 'missing' ? null : reading.detail;
    // The fleet does not wait for its phones: the broker runs without them and says so.
    if (this.damage !== null)
      wireLogger.error('[wire] the list of devices cannot be read; no device connects', {
        path,
        detail: this.damage,
      });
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
    // A repeated pairing with the same key is the device whose first answer was lost on the way.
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
    const invitation = this.openInvitation(id);
    if (
      invitation === undefined ||
      !PAIRING_CODE.verifyDigest(pairing.code, invitation.codeSha256) ||
      !this.mayHave(invitation.invitedBy)
    )
      return {
        ok: false,
        reason: 'pairing-refused',
        detail:
          known === undefined
            ? 'no open invitation for this code'
            : 'the invitation was used by another key',
      };
    // Refused before the invitation is spent: a key of another form would not be let in again.
    if (!DEVICE_KEY.isWellFormed(token))
      return {
        ok: false,
        reason: 'pairing-refused',
        detail: 'the key of a device is 32 random bytes in base64url',
      };
    const device: Device = {
      id,
      name: pairing.name,
      invitedBy: invitation.invitedBy,
      nodes: invitation.nodes,
      tokenSha256: DEVICE_KEY.hash(token),
      pairedAt: new Date(this.now()).toISOString(),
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
    this.invitations.delete(id);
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
    // Hex keeps the name a node-id slug; 80 bits, so it meets no other device and no node by chance.
    const device = `device-${randomBytes(10).toString('hex')}`;
    const { raw: code, hash: codeSha256 } = PAIRING_CODE.generate();
    const expiresAt = this.now() + DEVICE_INVITATION_TTL_MS;
    this.invitations.set(device, {
      invitedBy: by,
      nodes,
      codeSha256,
      expiresAt,
    });
    this.audit.write({ kind: 'device', action: 'invited', device, by, nodes });
    return {
      status: 'invited',
      device,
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
        .map(({ id, name, nodes, pairedAt }) => ({
          device: id,
          name,
          nodes,
          pairedAt,
          connected: this.connections.has(id),
        })),
    };
  }

  /**
   * Closes what the device holds now; its key is refused from the next handshake on. Any machine the
   * device may call may do it: a phone is lost on a day when the one that invited it is off.
   */
  revoke(by: NodeId, id: NodeId): DeviceRevokeAck {
    if (this.damage !== null) return this.damaged();
    // An invitation not yet used is withdrawn by the same act: its code is on somebody's screen.
    const invited = this.invitations.get(id)?.nodes.includes(by) === true;
    if (invited) this.invitations.delete(id);
    const device = this.devices.get(id);
    if (device === undefined || !device.nodes.includes(by))
      return { status: invited ? 'revoked' : 'unknown' };
    this.devices.delete(id);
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
    const oldest = [...held.entries()].slice(0, -MAX_CONNECTIONS_PER_DEVICE);
    for (const [, dropOldest] of oldest) dropOldest();
  }

  detach(id: NodeId, socketId: string): void {
    const held = this.connections.get(id);
    held?.delete(socketId);
    if (held?.size === 0) this.connections.delete(id);
  }

  /** The nodes this device may call; undefined for anything that is not a paired device. */
  nodesOf(id: NodeId): readonly NodeId[] | undefined {
    return this.devices.get(id)?.nodes;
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

  private openInvitation(id: NodeId): Invitation | undefined {
    this.dropExpired();
    return this.invitations.get(id);
  }

  private dropExpired(): void {
    for (const [id, invitation] of this.invitations)
      if (invitation.expiresAt <= this.now()) this.invitations.delete(id);
  }

  private save(): void {
    ensureStateDir(this.path);
    writePrivateText(
      this.path,
      `${JSON.stringify({ version: 1, devices: [...this.devices.values()] }, null, 2)}\n`,
    );
  }
}
