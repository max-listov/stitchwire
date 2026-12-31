import type { DeviceInvite } from '../../../contracts/src/device/contracts.ts';
import type { FleetBundle } from '../../../contracts/src/fleet/bundle.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import type {
  EventDeclare,
  EventDeclareAck,
} from '../../../contracts/src/protocol/topic.ts';
import type {
  ServiceDeclare,
  ServiceDeclareAck,
} from '../../../contracts/src/service/declaration.ts';
import { wireLogger } from '../logger.ts';
import { LANE_ACK_TIMEOUT_MS, type LaneClient } from './lane-contract.ts';

/** Declarations and signed fleet exchange share one bounded, nullable acknowledgement policy.
 * The realtime contract validates input and acknowledgements at the transport boundary. */
export function createLaneControl(
  client: LaneClient,
  lane: string,
  ackTimeoutMs = LANE_ACK_TIMEOUT_MS,
) {
  const request = async <Value>(
    send: () => Promise<Value>,
    subject: string,
  ): Promise<Value | null> => {
    if (!client.connected) return null;
    try {
      return await send();
    } catch (error) {
      wireLogger.error(`[wire] ${subject} was not answered`, { lane, error });
      return null;
    }
  };
  let fleetOffer: (serial: number) => void = () => {};
  client.on('fleet:offer', (offer) => fleetOffer(offer.serial));
  let serviceDeclareAck: (ack: ServiceDeclareAck) => void = () => {};
  client.on('service:declare-ack', (ack) => serviceDeclareAck(ack));
  let topicDeclareAck: (ack: EventDeclareAck) => void = () => {};
  client.on('event:declare-ack', (ack) => topicDeclareAck(ack));
  return {
    declareTopics: (value: EventDeclare) =>
      request(
        () => client.request('event:declare', value, { timeoutMs: ackTimeoutMs }),
        'topic declaration',
      ),
    declareServices: (value: ServiceDeclare) =>
      request(
        () => client.request('service:declare', value, { timeoutMs: ackTimeoutMs }),
        'service declaration',
      ),
    syncFleet: (serial: number | null) =>
      request(
        () => client.request('fleet:sync', { serial }, { timeoutMs: ackTimeoutMs }),
        'fleet bundle sync',
      ),
    publishFleet: (bundle: FleetBundle) =>
      request(
        () => client.request('fleet:publish', { bundle }, { timeoutMs: ackTimeoutMs }),
        'fleet bundle publication',
      ),
    readBrokerHealth: () =>
      request(
        () => client.request('broker:health', { timeoutMs: ackTimeoutMs }),
        'broker health read',
      ),
    inviteDevice: (value: DeviceInvite) =>
      request(
        () => client.request('device:invite', value, { timeoutMs: ackTimeoutMs }),
        'device invitation',
      ),
    listDevices: () =>
      request(
        () => client.request('device:list', { timeoutMs: ackTimeoutMs }),
        'device list',
      ),
    revokeDevice: (device: NodeId) =>
      request(
        () => client.request('device:revoke', { device }, { timeoutMs: ackTimeoutMs }),
        'device revocation',
      ),
    onFleetOffer: (listener: (serial: number) => void): void => {
      fleetOffer = listener;
    },
    onServiceDeclareAck: (listener: (ack: ServiceDeclareAck) => void): void => {
      serviceDeclareAck = listener;
    },
    onTopicDeclareAck: (listener: (ack: EventDeclareAck) => void): void => {
      topicDeclareAck = listener;
    },
  };
}
