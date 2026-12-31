import { dirname, join } from 'node:path';
import { readJsonOnce } from 'stitchkit/files';
import { z } from 'zod';
import type { DeviceRevocationStatus } from '../../../contracts/src/door/status.ts';
import {
  type NodeId,
  NodeIdSchema,
  SLUG_PATTERN,
} from '../../../contracts/src/protocol/identity.ts';
import { ensureStateDir, MAX_CONFIG_FILE_BYTES } from '../config/io.ts';
import { writePrivateText } from '../config/private-file.ts';
import { wireLogger } from '../logger.ts';

const LaneIdSchema = z.string().regex(SLUG_PATTERN);

const RevokedDevicesFileSchema = z.strictObject({
  version: z.literal(1),
  /** Map from device id to the broker lane ids that have not yet acknowledged its revocation. */
  pending: z.record(NodeIdSchema, z.array(LaneIdSchema)),
});

/**
 * Durable per-node pending device revocations.
 *
 * When a device is revoked while one or more broker lanes are offline, those lanes are recorded
 * here (`0600`, beside `agent.sock`) so that:
 * - this node rejects incoming calls and streams from that device immediately across every broker,
 *   including after a restart of the agent;
 * - as soon as each silent broker reconnects, the agent delivers `device:revoke` on the connect
 *   event and removes that lane once acknowledged (`revoked` or `unknown`). Once every pending lane
 *   clears, the device entry is deleted so a later fresh pairing is not blocked.
 *
 * Fail-closed on corruption: when `revoked-devices.json` exists but cannot be read or validated,
 * `damage` is recorded, every device call/stream is refused (`isRevoked() === true`), and the
 * damaged file is never overwritten until repaired.
 */
export class RevokedDeviceStore {
  private readonly pending = new Map<NodeId, Set<string>>();
  private readonly listeners = new Set<() => void>();
  /** Why the file could not be read; while set every device is refused and the file is untouched. */
  private readonly _damage: string | null;

  constructor(private readonly path: string) {
    const reading = readJsonOnce(path, RevokedDevicesFileSchema, {
      limit: MAX_CONFIG_FILE_BYTES,
    });
    if (reading.state === 'read') {
      for (const [device, lanes] of Object.entries(reading.value.pending)) {
        if (lanes.length > 0) this.pending.set(device, new Set(lanes));
      }
    }
    this._damage =
      reading.state === 'read' || reading.state === 'missing' ? null : reading.detail;
    if (this._damage !== null) {
      wireLogger.error(
        '[wire] pending device revocations file cannot be read; all devices refused',
        { path, detail: this._damage },
      );
    }
  }

  /** Non-null when `revoked-devices.json` was damaged at startup. */
  get damage(): string | null {
    return this._damage;
  }

  /** Status summary for `/status`, omitted when healthy with zero pending revocations. */
  status(): DeviceRevocationStatus | undefined {
    if (this._damage === null && this.pending.size === 0) return undefined;
    return {
      pendingRevocations: this.pending.size,
      damage: this._damage === null ? null : this._damage.slice(0, 512),
    };
  }

  /** True when the store is damaged (fail-closed for all devices) or `device` has pending lanes. */
  isRevoked(device: NodeId): boolean {
    if (this._damage !== null) return true;
    const lanes = this.pending.get(device);
    return lanes !== undefined && lanes.size > 0;
  }

  /** Subscribe to durable revocation queue changes (e.g. for `/wire/state` push updates). */
  onChange(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  private emitChange(): void {
    for (const listener of this.listeners) listener();
  }

  /**
   * Records silent lanes that still need `device:revoke` once they reconnect.
   * Throws when the store file is damaged (without touching it) or when writing fails so the
   * caller never reports a revocation that would be lost across a restart.
   */
  queue(device: NodeId, lanes: readonly string[]): void {
    if (lanes.length === 0) return;
    if (this._damage !== null) {
      throw new Error(`pending device revocations file cannot be read: ${this._damage}`);
    }
    const set = this.pending.get(device) ?? new Set<string>();
    for (const lane of lanes) {
      set.add(lane);
    }
    this.pending.set(device, set);
    this.save();
    this.emitChange();
  }

  /** Marks `lane` as settled for `device`; removes `device` once no pending lanes remain. */
  clearLane(device: NodeId, lane: string): void {
    if (this._damage !== null) return;
    const set = this.pending.get(device);
    if (set === undefined || !set.delete(lane)) return;
    const wasEmpty = set.size === 0;
    if (wasEmpty) this.pending.delete(device);
    try {
      this.save();
      this.emitChange();
    } catch (error) {
      // Restore in memory so a failed write does not drop the pending revocation prematurely.
      set.add(lane);
      if (wasEmpty) this.pending.set(device, set);
      wireLogger.error('[wire] could not write pending device revocations file', {
        path: this.path,
        error,
      });
    }
  }

  /** Devices awaiting `device:revoke` delivery on `lane`. */
  pendingForLane(lane: string): NodeId[] {
    if (this._damage !== null) return [];
    const result: NodeId[] = [];
    for (const [device, lanes] of this.pending) {
      if (lanes.has(lane)) result.push(device);
    }
    return result;
  }

  private save(): void {
    ensureStateDir(this.path);
    const pending: Record<string, string[]> = {};
    for (const [device, lanes] of this.pending) {
      if (lanes.size > 0) pending[device] = [...lanes].sort();
    }
    writePrivateText(this.path, `${JSON.stringify({ version: 1, pending }, null, 2)}\n`);
  }
}

/** Path beside `agent.sock` where pending device revocations survive agent restarts. */
export function revokedDevicesPath(agentSocket: string): string {
  return join(dirname(agentSocket), 'revoked-devices.json');
}
