/**
 * The broker authenticates nodes, enforces admission and routes calls, streams and events.
 * It never executes commands. Event bodies may remain in bounded volatile retention;
 * durable history and domain reconciliation belong to the service owner.
 * The credential registry stores digests; the trusted broker sees authentication tokens
 * and routed payloads in memory.
 *
 * It listens on loopback. TLS and the public edge belong to the reverse proxy in front of it — the
 * one already renewing certificates for everything else on that machine.
 */

import type {
  ApplicationShutdownOptions,
  ApplicationShutdownResult,
} from 'stitchkit/application';
import { defineContract } from '../../../contracts/src/define-contract.ts';
import type { DeviceRefusalReason } from '../../../contracts/src/device/contracts.ts';
import {
  BrokerHealthAnswerSchema,
  type EventLoopDelaySnapshot,
  type TransportObservationSnapshot,
} from '../../../contracts/src/protocol/broker-health.ts';
import type { BrokerConfig } from '../config/broker.ts';
import type { InPlaceUpdateResult } from './config-update.ts';

export type { EventLoopDelaySnapshot, TransportObservationSnapshot };

/** The connection identity the handshake gate proves once; every handler reads it typed instead of
 *  re-deriving it from `String(raw.data.x)` casts. */
export type WireIdentity = NodeIdentity | DeviceIdentity | RefusedDevice;

export interface NodeIdentity {
  kind: 'node';
  nodeId: string;
  serves: boolean;
  version: string;
  protocolVersion: number;
  /** Offline ISO 3166-1 alpha-2 country observed from the peer IP at admission, or `null`. */
  country: string | null;
}

/** A device a node invited; `nodeId` is its own name, and it is on no roster. */
export interface DeviceIdentity {
  kind: 'device';
  nodeId: string;
  version: string;
  protocolVersion: number;
}

/**
 * A device whose handshake failed. The framework's refusal carries no reason, and the person holding
 * the phone needs one, so the connection is let through to be told and closed; nothing is bound to it.
 */
export interface RefusedDevice {
  kind: 'refused-device';
  reason: DeviceRefusalReason;
}

export const healthContract = defineContract(
  { prefix: 'health', scope: 'public' },
  {
    get: {
      method: 'GET',
      path: '/',
      desc: 'Broker liveness; the whole snapshot only to a reader on the broker machine',
      output: BrokerHealthAnswerSchema,
    },
  },
);

export interface BrokerHandle {
  stop(options?: ApplicationShutdownOptions): Promise<ApplicationShutdownResult>;
  update(
    config: BrokerConfig,
    options?: { readonly configSha256?: string },
  ): InPlaceUpdateResult;
  port: number;
}
