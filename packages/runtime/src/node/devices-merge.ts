import { X509Certificate } from 'node:crypto';
import {
  DEVICE_PAIRING_LINK_PREFIX,
  type DeviceInvitationId,
  type DevicePairingLink,
  type DevicePermissions,
} from '../../../contracts/src/device/contracts.ts';
import type {
  LocalDeviceBrokerState,
  LocalDeviceRow,
} from '../../../contracts/src/door/devices.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';

/** SHA-256 of the certificate itself (DER), which is what a TLS client on a phone is handed. */
export const certificateDigest = (pem: string): string =>
  new X509Certificate(pem).fingerprint256.replaceAll(':', '').toLowerCase();

export function pairingLink(link: DevicePairingLink): string {
  return `${DEVICE_PAIRING_LINK_PREFIX}${Buffer.from(JSON.stringify(link)).toString('base64url')}`;
}

export function samePermissionSet(
  left: readonly string[] | null,
  right: readonly string[] | null,
): boolean {
  if (left === null || right === null) return left === right;
  if (left.length !== right.length) return false;
  const a = [...left].sort();
  const b = [...right].sort();
  return a.every((value, index) => value === b[index]);
}

export interface BrokerDeviceRow {
  device: NodeId;
  name: string;
  nodes: NodeId[];
  pairedAt: string;
  connected: boolean;
  lastSeenAt?: string | null;
  permissions?: DevicePermissions | null;
  invitation?: DeviceInvitationId;
}

/**
 * Merges per-broker device lists into one canonical row per device: earliest `pairedAt`, latest
 * `lastSeenAt`, `connected` when live on any broker, effective `permissions` (null when any paired
 * broker is unrestricted, otherwise sorted union), and per-broker presence entries.
 */
export function mergeBrokerDeviceRows(
  answered: readonly { lane: string; rows: ReadonlyMap<NodeId, BrokerDeviceRow> }[],
): LocalDeviceRow[] {
  const deviceIds = new Set<NodeId>();
  for (const { rows } of answered) {
    for (const id of rows.keys()) deviceIds.add(id);
  }

  const devices: LocalDeviceRow[] = [];
  for (const id of deviceIds) {
    let name = '';
    let earliestPairedAt = '';
    let latestSeenAt: string | null = null;
    let connected = false;
    let unrestricted = false;
    const permissionSet = new Set<string>();
    const nodeSet = new Set<NodeId>();
    const invitationSet = new Set<DeviceInvitationId>();
    const brokers: LocalDeviceBrokerState[] = [];

    for (const { lane, rows } of answered) {
      const row = rows.get(id);
      if (row === undefined) {
        brokers.push({
          lane,
          paired: false,
          connected: false,
          pairedAt: null,
          lastSeenAt: null,
          permissions: null,
        });
        continue;
      }
      if (name === '') name = row.name;
      if (earliestPairedAt === '' || row.pairedAt < earliestPairedAt) {
        earliestPairedAt = row.pairedAt;
      }
      const brokerLastSeen = row.lastSeenAt ?? null;
      if (
        brokerLastSeen !== null &&
        (latestSeenAt === null || brokerLastSeen > latestSeenAt)
      ) {
        latestSeenAt = brokerLastSeen;
      }
      const brokerPerms = row.permissions ?? null;
      if (brokerPerms === null) unrestricted = true;
      else for (const perm of brokerPerms) permissionSet.add(perm);
      if (row.connected) connected = true;
      for (const node of row.nodes) nodeSet.add(node);
      if (row.invitation !== undefined) invitationSet.add(row.invitation);
      brokers.push({
        lane,
        paired: true,
        connected: row.connected,
        pairedAt: row.pairedAt,
        lastSeenAt: brokerLastSeen,
        permissions: brokerPerms === null ? null : [...brokerPerms],
        ...(row.invitation === undefined ? {} : { invitation: row.invitation }),
      });
    }

    const mergedPermissions =
      unrestricted || permissionSet.size === 0 ? null : [...permissionSet].sort();

    devices.push({
      device: id,
      name,
      nodes: [...nodeSet],
      pairedAt: earliestPairedAt,
      connected,
      lastSeenAt: latestSeenAt,
      permissions: mergedPermissions,
      invitations: [...invitationSet],
      brokers,
    });
  }

  devices.sort(
    (left, right) =>
      left.pairedAt.localeCompare(right.pairedAt) ||
      left.device.localeCompare(right.device),
  );
  return devices;
}
