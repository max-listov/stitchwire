import { basename, dirname, join } from 'node:path';
import { readJsonOnce } from 'stitchkit/files';
import { z } from 'zod';
import {
  type DeviceInvitationId,
  DeviceInvitationIdSchema,
  DeviceNameSchema,
  DeviceNodesSchema,
  DevicePermissionsSchema,
  MAX_DEVICES,
} from '../../../contracts/src/device/contracts.ts';
import { type NodeId, NodeIdSchema } from '../../../contracts/src/protocol/identity.ts';
import { ensureStateDir, MAX_CONFIG_FILE_BYTES } from '../config/io.ts';
import { writePrivateText } from '../config/private-file.ts';
import { wireLogger } from '../logger.ts';

/**
 * Authoritative broker device list (`devices.json`).
 *
 * Only access-controlling fields are written back to disk (`id`, `name`, `invitedBy`, `nodes`,
 * `tokenSha256`, `pairedAt`, plus `permissions` only when restricted). That keeps an unrestricted
 * `devices.json` strictly readable by `0.70.0` on rollback while ensuring `0.70.0` refuses a file
 * containing restricted devices rather than silently granting them full access. Non-authoritative
 * fields (`lastSeenAt`, `invitation`) live in `device-metadata.json`; legacy `invitation` is
 * accepted on read so pre-split files migrate cleanly without losing access.
 */
const StoredDeviceReadSchema = z.strictObject({
  id: NodeIdSchema,
  name: DeviceNameSchema,
  /** The node that invited it, for the journal; it has no more say than the others. */
  invitedBy: NodeIdSchema,
  /** The nodes it may call, and each of them may revoke it. */
  nodes: DeviceNodesSchema,
  tokenSha256: z.string().regex(/^[0-9a-f]{64}$/),
  pairedAt: z.iso.datetime(),
  /** Optional permission set chosen at invite time; absent means unrestricted device access. */
  permissions: DevicePermissionsSchema.optional(),
  /** Legacy pre-split field tolerated on read and moved to `device-metadata.json` on save. */
  invitation: DeviceInvitationIdSchema.optional(),
});

const DeviceFileSchema = z.strictObject({
  version: z.literal(1),
  devices: z.array(StoredDeviceReadSchema).max(MAX_DEVICES),
});

export type StoredDevice = Omit<z.infer<typeof StoredDeviceReadSchema>, 'invitation'>;

const DeviceMetadataEntrySchema = z.strictObject({
  lastSeenAt: z.iso.datetime().optional(),
  invitation: DeviceInvitationIdSchema.optional(),
});
type DeviceMetadataEntry = z.infer<typeof DeviceMetadataEntrySchema>;

const DeviceMetadataFileSchema = z.strictObject({
  version: z.literal(1),
  devices: z.record(NodeIdSchema, DeviceMetadataEntrySchema),
});

/** Companion file beside `devices.json` holding non-authoritative `lastSeenAt` and `invitation`. */
export function deviceMetadataPath(devicesFilePath: string): string {
  const base = basename(devicesFilePath);
  return join(
    dirname(devicesFilePath),
    base === 'devices.json' ? 'device-metadata.json' : `${base}.meta.json`,
  );
}

export function readDeviceFile(path: string): {
  devices: StoredDevice[];
  legacyInvitations: Map<NodeId, DeviceInvitationId>;
  damage: string | null;
} {
  const reading = readJsonOnce(path, DeviceFileSchema, {
    limit: MAX_CONFIG_FILE_BYTES,
  });
  if (reading.state === 'read') {
    const legacyInvitations = new Map<NodeId, DeviceInvitationId>();
    const devices: StoredDevice[] = reading.value.devices.map((entry) => {
      const { invitation, ...authoritative } = entry;
      if (invitation !== undefined) legacyInvitations.set(entry.id, invitation);
      return authoritative;
    });
    return { devices, legacyInvitations, damage: null };
  }
  return {
    devices: [],
    legacyInvitations: new Map(),
    damage: reading.state === 'missing' ? null : reading.detail,
  };
}

export function writeDeviceFile(path: string, devices: Iterable<StoredDevice>): void {
  ensureStateDir(path);
  const serialized = [...devices].map(
    ({ id, name, invitedBy, nodes, tokenSha256, pairedAt, permissions }) => ({
      id,
      name,
      invitedBy,
      nodes,
      tokenSha256,
      pairedAt,
      ...(permissions === undefined ? {} : { permissions }),
    }),
  );
  writePrivateText(
    path,
    `${JSON.stringify({ version: 1, devices: serialized }, null, 2)}\n`,
  );
}

function readDeviceMetadataFile(path: string): {
  entries: Map<NodeId, DeviceMetadataEntry>;
  warning: string | null;
} {
  const reading = readJsonOnce(path, DeviceMetadataFileSchema, {
    limit: MAX_CONFIG_FILE_BYTES,
  });
  if (reading.state === 'read') {
    const entries = new Map<NodeId, DeviceMetadataEntry>();
    for (const [id, entry] of Object.entries(reading.value.devices)) {
      entries.set(id, entry);
    }
    return { entries, warning: null };
  }
  return {
    entries: new Map(),
    warning: reading.state === 'missing' ? null : reading.detail,
  };
}

function writeDeviceMetadataFile(
  path: string,
  entries: ReadonlyMap<NodeId, DeviceMetadataEntry>,
): void {
  ensureStateDir(path);
  const serialized: Record<string, DeviceMetadataEntry> = {};
  for (const [id, entry] of entries) {
    if (entry.lastSeenAt === undefined && entry.invitation === undefined) continue;
    serialized[id] = {
      ...(entry.lastSeenAt === undefined ? {} : { lastSeenAt: entry.lastSeenAt }),
      ...(entry.invitation === undefined ? {} : { invitation: entry.invitation }),
    };
  }
  writePrivateText(
    path,
    `${JSON.stringify({ version: 1, devices: serialized }, null, 2)}\n`,
  );
}

/**
 * Throttled companion store for non-authoritative device metadata (`lastSeenAt`, `invitation`).
 * Never writes to `devices.json` and never blocks device admission if missing, damaged or unwritable.
 */
export class DeviceMetadataStore {
  private readonly path: string;
  private readonly entries = new Map<NodeId, DeviceMetadataEntry>();
  private readonly persistedLastSeenMs = new Map<NodeId, number>();
  private dirty = false;

  constructor(
    devicesFilePath: string,
    knownDevices: readonly StoredDevice[],
    legacyInvitations: ReadonlyMap<NodeId, DeviceInvitationId>,
    private readonly now: () => number,
    private readonly persistIntervalMs: number,
  ) {
    this.path = deviceMetadataPath(devicesFilePath);
    const loaded = readDeviceMetadataFile(this.path);
    if (loaded.warning !== null) {
      wireLogger.warn(
        '[wire] device metadata cannot be read; continuing without last-seen/invitation metadata',
        { path: this.path, detail: loaded.warning },
      );
    }
    for (const device of knownDevices) {
      const fromMeta = loaded.entries.get(device.id);
      const legacy = legacyInvitations.get(device.id);
      const entry: DeviceMetadataEntry = {
        ...(fromMeta?.lastSeenAt === undefined
          ? {}
          : { lastSeenAt: fromMeta.lastSeenAt }),
        ...(fromMeta?.invitation !== undefined
          ? { invitation: fromMeta.invitation }
          : legacy !== undefined
            ? { invitation: legacy }
            : {}),
      };
      if (entry.lastSeenAt !== undefined || entry.invitation !== undefined) {
        this.entries.set(device.id, entry);
      }
      if (entry.lastSeenAt !== undefined) {
        const parsedMs = Date.parse(entry.lastSeenAt);
        if (Number.isFinite(parsedMs)) this.persistedLastSeenMs.set(device.id, parsedMs);
      }
    }
  }

  get(id: NodeId): DeviceMetadataEntry | undefined {
    return this.entries.get(id);
  }

  recordPaired(id: NodeId, lastSeenAt: string, invitation: DeviceInvitationId): void {
    this.entries.set(id, { lastSeenAt, invitation });
    this.save();
  }

  recordActivity(id: NodeId): void {
    const nowMs = this.now();
    const existing = this.entries.get(id);
    this.entries.set(id, {
      ...(existing?.invitation === undefined ? {} : { invitation: existing.invitation }),
      lastSeenAt: new Date(nowMs).toISOString(),
    });
    const persisted = this.persistedLastSeenMs.get(id);
    if (persisted === undefined || nowMs - persisted >= this.persistIntervalMs) {
      this.save();
    } else {
      this.dirty = true;
    }
  }

  delete(id: NodeId): void {
    this.entries.delete(id);
    this.persistedLastSeenMs.delete(id);
  }

  save(): void {
    try {
      writeDeviceMetadataFile(this.path, this.entries);
      this.dirty = false;
      for (const [id, entry] of this.entries) {
        if (entry.lastSeenAt === undefined) continue;
        const parsedMs = Date.parse(entry.lastSeenAt);
        if (Number.isFinite(parsedMs)) this.persistedLastSeenMs.set(id, parsedMs);
      }
    } catch (error) {
      this.dirty = true;
      wireLogger.error('[wire] could not persist device metadata', {
        path: this.path,
        error,
      });
    }
  }

  flush(): void {
    if (this.dirty) this.save();
  }
}
