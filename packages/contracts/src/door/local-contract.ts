import { defineContract } from '../define-contract.ts';
import { PeerObservationSchema, PeerRequestSchema } from '../peer-contract.ts';
import type { EventError, EventFrame, EventGap } from '../protocol/event.ts';
import type { Result } from '../protocol/rpc.ts';
import {
  type StreamChunk,
  type StreamEnd,
  type StreamError,
  toBase64StreamChunk,
} from '../protocol/stream.ts';
import {
  LocalBrokerHealthRequestSchema,
  LocalBrokerHealthSchema,
} from './broker-health.ts';
import { LOCAL_API_VERSION } from './common.ts';
import {
  LocalDeviceInviteRequestSchema,
  LocalDeviceInviteSchema,
  LocalDeviceListRequestSchema,
  LocalDeviceListSchema,
  LocalDeviceRevokeRequestSchema,
  LocalDeviceRevokeSchema,
} from './devices.ts';
import type { EventSubscriptionState } from './event-lifecycle.ts';
import { DOOR_ROUTE_SPEC } from './paths.ts';
import { LOCAL_CALL_ENVELOPE_BYTES } from './request-bounds.ts';
import { LocalCallSchema } from './requests.ts';
import {
  type LocalEventDelivery,
  type LocalResult,
  LocalResultSchema,
  type LocalStreamEvent,
} from './results.ts';
import { LocalStatusSchema } from './status.ts';

/** What the node hands over internally: a wire frame. The three functions below are the ONLY place
 *  the wire's version is swapped for the door's, so no other file has to remember that these are two
 *  contracts which merely happen to carry the same fields today. */
export type StreamConsumerFrame = StreamChunk | StreamEnd | StreamError;
export type EventDeliveryFrame =
  EventFrame | EventGap | EventError | EventSubscriptionState;

export function toLocalResult(result: Result): LocalResult {
  return { ...result, v: LOCAL_API_VERSION };
}

export function toLocalStreamEvent(event: StreamConsumerFrame): LocalStreamEvent {
  // The door's stream handler validates every yielded item against `LocalStreamEventSchema`.
  if ('encoding' in event && event.encoding === 'raw') {
    return { ...toBase64StreamChunk(event), v: LOCAL_API_VERSION };
  }
  return { ...event, v: LOCAL_API_VERSION };
}

export function toLocalEventDelivery(delivery: EventDeliveryFrame): LocalEventDelivery {
  // The door's event stream handler validates every yielded item against `LocalEventDeliverySchema`.
  return { ...delivery, v: LOCAL_API_VERSION };
}

export const localContract = defineContract(
  { prefix: DOOR_ROUTE_SPEC.local.prefix, scope: 'public' },
  {
    peerObservation: {
      method: 'POST',
      path: DOOR_ROUTE_SPEC.local.paths.peerObservation,
      desc: 'Bounded native caller-to-peer RTT on a declared broker route',
      input: PeerRequestSchema,
      output: PeerObservationSchema,
    },
    call: {
      method: 'POST',
      path: DOOR_ROUTE_SPEC.local.paths.call,
      desc: 'Run an allowed command on another node and return its result',
      input: LocalCallSchema,
      maxJsonBodyBytes: LOCAL_CALL_ENVELOPE_BYTES,
      output: LocalResultSchema,
    },
    status: {
      method: 'GET',
      path: DOOR_ROUTE_SPEC.local.paths.status,
      desc: 'This agent’s link to the broker and the roster it can see',
      output: LocalStatusSchema,
    },
    brokerHealth: {
      method: 'POST',
      path: DOOR_ROUTE_SPEC.local.paths.brokerHealth,
      desc: 'A broker’s whole health snapshot, read over this agent’s own lane',
      input: LocalBrokerHealthRequestSchema,
      output: LocalBrokerHealthSchema,
    },
    inviteDevice: {
      method: 'POST',
      path: DOOR_ROUTE_SPEC.local.paths.inviteDevice,
      desc: 'A one-time invitation for a phone, as the text of a QR code',
      input: LocalDeviceInviteRequestSchema,
      output: LocalDeviceInviteSchema,
    },
    listDevices: {
      method: 'GET',
      path: DOOR_ROUTE_SPEC.local.paths.listDevices,
      desc: 'The devices paired with this machine',
      input: LocalDeviceListRequestSchema,
      output: LocalDeviceListSchema,
    },
    revokeDevice: {
      method: 'POST',
      path: DOOR_ROUTE_SPEC.local.paths.revokeDevice,
      desc: 'Put one device out: its connection ends and its key opens nothing',
      input: LocalDeviceRevokeRequestSchema,
      output: LocalDeviceRevokeSchema,
    },
  },
);
