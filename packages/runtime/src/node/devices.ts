import { X509Certificate } from 'node:crypto';
import {
  DEVICE_PAIRING_LINK_PREFIX,
  type DeviceInviteAck,
  type DeviceListAck,
  type DevicePairingLink,
  type DeviceRevokeAck,
} from '../../../contracts/src/device/contracts.ts';
import type {
  LocalDeviceInvite,
  LocalDeviceInviteRequest,
  LocalDeviceList,
  LocalDeviceListRequest,
  LocalDeviceRevoke,
  LocalDeviceRevokeRequest,
  LocalDeviceUnavailableReason,
} from '../../../contracts/src/door/devices.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import { isLoopbackHost } from '../broker/handshake.ts';
import type { BrokerEndpoint } from '../config/node.ts';

interface DeviceLane {
  endpoint: Pick<BrokerEndpoint, 'id' | 'url' | 'certificate'>;
  agent: {
    readonly connected: boolean;
    /** Null when the broker did not answer. */
    inviteDevice(nodes: NodeId[]): Promise<DeviceInviteAck | null>;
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

/** SHA-256 of the certificate itself (DER), which is what a TLS client on a phone is handed. */
const certificateDigest = (pem: string): string =>
  new X509Certificate(pem).fingerprint256.replaceAll(':', '').toLowerCase();

function pairingLink(link: DevicePairingLink): string {
  return `${DEVICE_PAIRING_LINK_PREFIX}${Buffer.from(JSON.stringify(link)).toString('base64url')}`;
}

/**
 * The devices of this node, over its own lanes: each broker keeps the ones that were paired with it,
 * and this node keeps nothing, so there is no second list to fall out of step.
 */
export class NodeDevices {
  constructor(
    private readonly nodeId: NodeId,
    private readonly lanes: readonly DeviceLane[],
  ) {}

  async invite(request: LocalDeviceInviteRequest): Promise<LocalDeviceInvite> {
    const lane =
      request.lane === undefined
        ? (this.lanes.find((candidate) => candidate.agent.connected) ?? this.lanes[0])
        : this.lanes.find((candidate) => candidate.endpoint.id === request.lane);
    if (lane === undefined)
      return {
        status: 'unavailable',
        lane: request.lane ?? null,
        reason: 'unknown-lane',
        detail: null,
      };
    const { id, url, certificate } = lane.endpoint;
    const nodes = [...new Set([this.nodeId, ...(request.nodes ?? [])])];
    const answer = await ask(lane, () => lane.agent.inviteDevice(nodes));
    if (!answer.ok) return { status: 'unavailable', lane: id, ...answer.unavailable };
    const { device, code, expiresAt, listens } = answer.ack;
    const urls =
      request.url !== undefined
        ? [request.url]
        : // A broker on this very machine is dialled on loopback, which on a phone is the phone.
          isLoopbackHost(new URL(url).hostname.replace(/^\[|\]$/g, ''))
          ? listens
          : [url];
    if (urls.length === 0) {
      // The code reaches nobody, so it does not stay open.
      await lane.agent.revokeDevice(device);
      return {
        status: 'unavailable',
        lane: id,
        reason: 'unreachable',
        detail:
          'this broker listens on this machine only: name the address a phone can dial, or let the broker listen on the network',
      };
    }
    return {
      status: 'invited',
      lane: id,
      device,
      expiresAt,
      link: pairingLink({
        v: 1,
        brokers: [
          {
            urls,
            ...(certificate === undefined
              ? {}
              : { certificateSha256: certificateDigest(certificate) }),
            device,
            code,
          },
        ],
        nodes,
        expiresAt,
      }),
    };
  }

  async list(request: LocalDeviceListRequest = {}): Promise<LocalDeviceList> {
    const answers = await this.askEach(request.lane, (lane) => lane.agent.listDevices());
    return {
      devices: answers.flatMap(({ lane, answer }) =>
        answer.ok ? answer.ack.devices.map((device) => ({ ...device, lane })) : [],
      ),
      unanswered: answers.flatMap(({ lane, answer }) =>
        answer.ok ? [] : [{ lane, ...answer.unavailable }],
      ),
    };
  }

  async revoke({ device, lane }: LocalDeviceRevokeRequest): Promise<LocalDeviceRevoke> {
    const answers = await this.askEach(lane, (one) => one.agent.revokeDevice(device));
    const revoked = answers.find(
      ({ answer }) => answer.ok && answer.ack.status === 'revoked',
    );
    if (revoked !== undefined) return { status: 'revoked', lane: revoked.lane };
    // A lane that did not answer may be the one that knows this device, so "unknown" would be a guess.
    const unanswered = answers.flatMap(({ lane, answer }) =>
      answer.ok ? [] : [{ lane, ...answer.unavailable }],
    );
    return unanswered.length === 0
      ? { status: 'unknown' }
      : { status: 'unavailable', unanswered };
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
