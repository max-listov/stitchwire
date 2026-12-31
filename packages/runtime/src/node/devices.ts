import { randomBytes } from 'node:crypto';
import type {
  DeviceInvitationId,
  DeviceInvite,
  DeviceInviteAck,
  DeviceListAck,
  DevicePermissions,
  DeviceRevokeAck,
} from '../../../contracts/src/device/contracts.ts';
import type {
  LocalDeviceInvite,
  LocalDeviceInviteRequest,
  LocalDeviceList,
  LocalDeviceListRequest,
  LocalDeviceRevoke,
  LocalDeviceRevokeRequest,
  LocalDeviceUnavailableReason,
  UnansweredLane,
} from '../../../contracts/src/door/devices.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import { isLoopbackHost } from '../broker/handshake.ts';
import type { BrokerEndpoint } from '../config/node.ts';
import { wireLogger } from '../logger.ts';
import {
  type BrokerDeviceRow,
  certificateDigest,
  mergeBrokerDeviceRows,
  pairingLink,
  samePermissionSet,
} from './devices-merge.ts';
import type { RevokedDeviceStore } from './revoked-devices.ts';

/** Maximum number of brokers carried inside a single v2 pairing link. */
const MAX_LINK_BROKERS = 4;

interface DeviceLane {
  endpoint: Pick<BrokerEndpoint, 'id' | 'url' | 'certificate'>;
  agent: {
    readonly connected: boolean;
    /** Null when the broker did not answer. */
    inviteDevice(request: DeviceInvite): Promise<DeviceInviteAck | null>;
    listDevices(): Promise<DeviceListAck | null>;
    revokeDevice(device: NodeId): Promise<DeviceRevokeAck | null>;
  };
}

type Unavailable = { reason: LocalDeviceUnavailableReason; detail: string | null };

const NO_ANSWER: Unavailable = {
  reason: 'failed',
  detail:
    'the broker did not answer within the lane deadline; one older than devices never does',
};

const OLDER_BROKER_DETAIL =
  'this broker is older than multi-broker invitations: update the broker first';

/** What went wrong with one lane, or its answer. */
async function ask<Ack extends { status: string; detail?: string }>(
  lane: DeviceLane,
  request: () => Promise<Ack | null>,
): Promise<{ ok: true; ack: Granted<Ack> } | { ok: false; unavailable: Unavailable }> {
  if (!lane.agent.connected)
    return { ok: false, unavailable: { reason: 'offline', detail: null } };
  const ack = await request();
  if (ack === null) return { ok: false, unavailable: NO_ANSWER };
  return isGranted(ack)
    ? { ok: true, ack }
    : { ok: false, unavailable: { reason: 'refused', detail: refusalDetail(ack) } };
}

type Granted<Ack> = Exclude<Ack, { status: 'refused' }>;
const isGranted = <Ack extends { status: string; detail?: string }>(
  ack: Ack,
): ack is Granted<Ack> => ack.status !== 'refused';
const refusalDetail = (ack: { detail?: string }): string | null => ack.detail ?? null;

/**
 * The devices of this node, across all of its broker lanes.
 *
 * - `invite` asks every broker lane (or one named lane) in parallel with one shared `invitation`
 *   id, collects up to four reachable brokers into a v2 pairing link, and reports any silent or
 *   refused brokers beside it. When `forDevice` is set, preserves the earliest `pairedAt` and
 *   targets brokers that do not yet hold that device.
 * - `list` merges all answering brokers into one row per device (earliest `pairedAt`, per-broker
 *   `paired` and `connected` flags) and names unanswered brokers separately.
 * - `revoke` asks every broker; any broker that did not answer is recorded in `revokedStore` so
 *   this node rejects calls/streams from the device immediately (surviving restarts) and delivers
 *   the revocation automatically when that broker reconnects.
 */
export class NodeDevices {
  private readonly flushingLanes = new Set<string>();

  constructor(
    private readonly nodeId: NodeId,
    private readonly lanes: readonly DeviceLane[],
    private readonly revokedStore?: RevokedDeviceStore,
    private readonly onLocalRevoke?: (device: NodeId) => void,
  ) {}

  /** Delivers any queued device revocations for `laneId` as soon as that broker lane connects. */
  laneChanged(laneId: string): void {
    const store = this.revokedStore;
    if (store === undefined) return;
    const lane = this.lanes.find((candidate) => candidate.endpoint.id === laneId);
    if (lane === undefined || !lane.agent.connected) return;
    if (store.pendingForLane(laneId).length === 0) return;
    void this.flushPendingRevocations(lane);
  }

  private async flushPendingRevocations(lane: DeviceLane): Promise<void> {
    const store = this.revokedStore;
    const laneId = lane.endpoint.id;
    if (store === undefined || this.flushingLanes.has(laneId)) return;
    this.flushingLanes.add(laneId);
    try {
      for (const device of store.pendingForLane(laneId)) {
        if (!lane.agent.connected) break;
        const answer = await ask(lane, () => lane.agent.revokeDevice(device));
        if (answer.ok) {
          store.clearLane(device, laneId);
          wireLogger.info('[wire] delivered queued device revocation on reconnect', {
            lane: laneId,
            device,
            status: answer.ack.status,
          });
        }
      }
    } finally {
      this.flushingLanes.delete(laneId);
    }
  }

  async invite(request: LocalDeviceInviteRequest): Promise<LocalDeviceInvite> {
    let targetLanes: DeviceLane[];
    if (request.lane !== undefined) {
      const found = this.lanes.find(
        (candidate) => candidate.endpoint.id === request.lane,
      );
      if (found === undefined) {
        return {
          status: 'unavailable',
          unanswered: [{ lane: request.lane, reason: 'unknown-lane', detail: null }],
        };
      }
      targetLanes = [found];
    } else {
      if (this.lanes.length === 0) {
        return {
          status: 'unavailable',
          unanswered: [{ lane: 'none', reason: 'unknown-lane', detail: null }],
        };
      }
      targetLanes = [...this.lanes];
    }

    if (request.url !== undefined && targetLanes.length > 1) {
      return {
        status: 'unavailable',
        unanswered: targetLanes.map((lane) => ({
          lane: lane.endpoint.id,
          reason: 'refused',
          detail: 'explicit url override requires naming a single lane',
        })),
      };
    }

    let preservedPairedAt = request.pairedAt;
    let effectivePermissions: DevicePermissions | undefined =
      request.permissions === null ? undefined : request.permissions;
    if (request.forDevice !== undefined) {
      const existing = await this.inspectExistingDevice(request.forDevice);
      if (preservedPairedAt === undefined) {
        if (existing.earliestPairedAt === null) {
          return {
            status: 'unavailable',
            unanswered: targetLanes.map((lane) => ({
              lane: lane.endpoint.id,
              reason: 'refused',
              detail: `${request.forDevice} is not known to any connected broker: pass pairedAt or reconnect a broker that holds it`,
            })),
          };
        }
        preservedPairedAt = existing.earliestPairedAt;
      }
      if (existing.permissionsConflict) {
        return {
          status: 'unavailable',
          unanswered: targetLanes.map((lane) => ({
            lane: lane.endpoint.id,
            reason: 'refused',
            detail: `${request.forDevice} has conflicting permission sets across connected brokers: revoke and pair again`,
          })),
        };
      }
      if (existing.knownPermissions !== undefined) {
        if (request.permissions === undefined) {
          effectivePermissions =
            existing.knownPermissions === null
              ? undefined
              : [...existing.knownPermissions];
        } else if (!samePermissionSet(request.permissions, existing.knownPermissions)) {
          return {
            status: 'unavailable',
            unanswered: targetLanes.map((lane) => ({
              lane: lane.endpoint.id,
              reason: 'refused',
              detail: `${request.forDevice} already holds different permissions on connected brokers: permissions cannot be changed when adding a broker`,
            })),
          };
        }
      } else if (request.permissions === undefined) {
        // No connected broker answered with `forDevice`: never silently grant unrestricted access,
        // because the offline broker may hold a restricted device. Caller must name permissions
        // explicitly (or pass `permissions: null` for unrestricted) or reconnect a broker.
        return {
          status: 'unavailable',
          unanswered: targetLanes.map((lane) => ({
            lane: lane.endpoint.id,
            reason: 'refused',
            detail: `${request.forDevice} is not known to any connected broker: pass permissions explicitly (or null for unrestricted) or reconnect a broker that holds it`,
          })),
        };
      }
      // When no explicit lane was named for `forDevice`, invite only brokers that lack it.
      if (request.lane === undefined) {
        targetLanes = targetLanes.filter(
          (lane) => !existing.presentOnLanes.has(lane.endpoint.id),
        );
        if (targetLanes.length === 0) {
          return {
            status: 'unavailable',
            unanswered: this.lanes.map((lane) => ({
              lane: lane.endpoint.id,
              reason: 'refused',
              detail: `${request.forDevice} is already paired on every broker`,
            })),
          };
        }
      }
    }

    const nodes = [...new Set([this.nodeId, ...(request.nodes ?? [])])];
    const invitation: DeviceInvitationId = `invite-${randomBytes(10).toString('hex')}`;
    const payload: DeviceInvite = {
      nodes,
      invitation,
      ...(request.forDevice === undefined ? {} : { forDevice: request.forDevice }),
      ...(preservedPairedAt === undefined ? {} : { pairedAt: preservedPairedAt }),
      ...(effectivePermissions === undefined
        ? {}
        : { permissions: effectivePermissions }),
    };

    const answers = await Promise.all(
      targetLanes.map(async (lane) => ({
        lane,
        answer: await ask(lane, () => lane.agent.inviteDevice(payload)),
      })),
    );

    const included: Array<{
      lane: string;
      urls: string[];
      certificateSha256?: string;
      code: string;
      expiresAt: string;
    }> = [];
    const unanswered: UnansweredLane[] = [];

    for (const { lane, answer } of answers) {
      const { id, url, certificate } = lane.endpoint;
      if (!answer.ok) {
        unanswered.push({ lane: id, ...answer.unavailable });
        continue;
      }
      const ack = answer.ack;
      if (ack.invitation === undefined) {
        // Legacy v1 broker: withdraw its unused v1 invitation and report that it must be updated.
        if (ack.device !== undefined) void lane.agent.revokeDevice(ack.device);
        unanswered.push({
          lane: id,
          reason: 'refused',
          detail: OLDER_BROKER_DETAIL,
        });
        continue;
      }
      const urls =
        request.url !== undefined
          ? [request.url]
          : // A broker on this very machine is dialled on loopback, which on a phone is the phone.
            isLoopbackHost(new URL(url).hostname.replace(/^\[|\]$/g, ''))
            ? ack.listens
            : [url];
      if (urls.length === 0) {
        // The code reaches nobody, so it does not stay open.
        await lane.agent.revokeDevice(ack.invitation);
        unanswered.push({
          lane: id,
          reason: 'unreachable',
          detail:
            'this broker listens on this machine only: name the address a phone can dial, or let the broker listen on the network',
        });
        continue;
      }
      if (included.length >= MAX_LINK_BROKERS) {
        await lane.agent.revokeDevice(ack.invitation);
        unanswered.push({
          lane: id,
          reason: 'refused',
          detail: `a pairing link carries at most ${MAX_LINK_BROKERS} brokers`,
        });
        continue;
      }
      included.push({
        lane: id,
        urls,
        ...(certificate === undefined
          ? {}
          : { certificateSha256: certificateDigest(certificate) }),
        code: ack.code,
        expiresAt: ack.expiresAt,
      });
    }

    if (included.length === 0) {
      return { status: 'unavailable', unanswered };
    }

    const expiresAt =
      included.map((item) => item.expiresAt).sort()[0] ?? new Date().toISOString();
    return {
      status: 'invited',
      invitation,
      lanes: included.map((item) => item.lane),
      unanswered,
      ...(request.forDevice === undefined ? {} : { forDevice: request.forDevice }),
      expiresAt,
      link: pairingLink({
        v: 2,
        brokers: included.map(({ urls, certificateSha256, code }) => ({
          urls,
          ...(certificateSha256 === undefined ? {} : { certificateSha256 }),
          code,
        })),
        nodes,
        expiresAt,
      }),
    };
  }

  private async inspectExistingDevice(deviceId: NodeId): Promise<{
    earliestPairedAt: string | null;
    presentOnLanes: Set<string>;
    /** `undefined` when no answering broker knows `deviceId`; `null` when unrestricted; array when restricted. */
    knownPermissions: DevicePermissions | null | undefined;
    permissionsConflict: boolean;
  }> {
    const answers = await this.askEach(undefined, (lane) => lane.agent.listDevices());
    let earliest: string | null = null;
    const presentOnLanes = new Set<string>();
    let knownPermissions: DevicePermissions | null | undefined;
    let permissionsConflict = false;
    for (const { lane, answer } of answers) {
      if (!answer.ok) continue;
      const row = answer.ack.devices.find((entry) => entry.device === deviceId);
      if (row === undefined) continue;
      presentOnLanes.add(lane);
      if (earliest === null || row.pairedAt < earliest) earliest = row.pairedAt;
      const rowPerms = row.permissions ?? null;
      if (knownPermissions === undefined) {
        knownPermissions = rowPerms === null ? null : [...rowPerms];
      } else if (!samePermissionSet(knownPermissions, rowPerms)) {
        permissionsConflict = true;
      }
    }
    return {
      earliestPairedAt: earliest,
      presentOnLanes,
      knownPermissions,
      permissionsConflict,
    };
  }

  async list(request: LocalDeviceListRequest = {}): Promise<LocalDeviceList> {
    const answers = await this.askEach(request.lane, (lane) => lane.agent.listDevices());
    const unanswered: UnansweredLane[] = [];
    const answered: Array<{ lane: string; rows: Map<NodeId, BrokerDeviceRow> }> = [];

    for (const { lane, answer } of answers) {
      if (!answer.ok) {
        unanswered.push({ lane, ...answer.unavailable });
        continue;
      }
      const rows = new Map<NodeId, BrokerDeviceRow>();
      for (const row of answer.ack.devices) rows.set(row.device, row);
      answered.push({ lane, rows });
    }

    return { devices: mergeBrokerDeviceRows(answered), unanswered };
  }

  async revoke({ device, lane }: LocalDeviceRevokeRequest): Promise<LocalDeviceRevoke> {
    if (
      lane !== undefined &&
      !this.lanes.some((candidate) => candidate.endpoint.id === lane)
    ) {
      return {
        status: 'unavailable',
        unanswered: [{ lane, reason: 'unknown-lane', detail: null }],
      };
    }

    const answers = await this.askEach(lane, (one) => one.agent.revokeDevice(device));
    const revoked: string[] = [];
    const pending: UnansweredLane[] = [];

    for (const { lane: laneId, answer } of answers) {
      if (!answer.ok) {
        pending.push({ lane: laneId, ...answer.unavailable });
        continue;
      }
      this.revokedStore?.clearLane(device, laneId);
      if (answer.ack.status === 'revoked') revoked.push(laneId);
    }

    if (pending.length > 0) {
      this.onLocalRevoke?.(device);
      if (this.revokedStore !== undefined) {
        try {
          this.revokedStore.queue(
            device,
            pending.map((entry) => entry.lane),
          );
        } catch (error) {
          wireLogger.error('[wire] could not persist pending device revocation', {
            device,
            lanes: pending.map((entry) => entry.lane),
            error,
          });
          const detail =
            this.revokedStore.damage !== null
              ? `the pending device revocations file cannot be read: ${this.revokedStore.damage}`.slice(
                  0,
                  512,
                )
              : `the device is blocked here while this agent runs, but pending revocations could not be written: after a restart a silent broker could let it back in (${error instanceof Error ? error.message : String(error)})`.slice(
                  0,
                  512,
                );
          return {
            status: 'unavailable',
            unanswered: pending.map((entry) => ({
              lane: entry.lane,
              reason: 'refused',
              detail,
            })),
          };
        }
      }
      return { status: 'revoked', revoked, pending };
    }

    if (revoked.length > 0) {
      this.onLocalRevoke?.(device);
      return { status: 'revoked', revoked, pending: [] };
    }
    return { status: 'unknown' };
  }

  /** Asks the named lane, or every one when none is named. */
  private async askEach<Ack extends { status: string; detail?: string }>(
    only: string | undefined,
    request: (lane: DeviceLane) => Promise<Ack | null>,
  ) {
    const lanes =
      only === undefined
        ? this.lanes
        : this.lanes.filter((lane) => lane.endpoint.id === only);
    if (only !== undefined && lanes.length === 0) {
      const unavailable: Unavailable = { reason: 'unknown-lane', detail: null };
      return [{ lane: only, answer: { ok: false as const, unavailable } }];
    }
    return Promise.all(
      lanes.map(async (lane) => ({
        lane: lane.endpoint.id,
        answer: await ask(lane, () => request(lane)),
      })),
    );
  }
}
