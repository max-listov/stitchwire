import { implement } from 'stitchkit/server';
import type { ApplicationStatus } from '../../../contracts/src/door/status.ts';
import type {
  BrokerHealth,
  BrokerHealthWithheld,
} from '../../../contracts/src/protocol/broker-health.ts';
import type { Presence } from '../../../contracts/src/protocol/presence.ts';
import {
  DEFAULT_WIRE_PROTOCOL_WINDOW,
  type ProtocolWindow,
} from '../../../contracts/src/protocol/protocol-version.ts';
import type { BrokerConfig } from '../config/broker.ts';
import { RELEASE_VERSION } from '../release-version.ts';
import type { Audit } from './audit.ts';
import { healthContract } from './contracts.ts';
import { isLoopbackHost } from './handshake.ts';
import { fleetStandingOf } from './health.ts';
import type { Registry } from './registry.ts';
import type { BrokerTransportObservation } from './transport-observation.ts';
import type { WireParts } from './wire-parts.ts';

/**
 * Whether a `/health` request comes from the broker's own machine, straight to its listener: the
 * socket peer is loopback and no proxy in front of the broker forwarded it. The proxy that
 * terminates TLS also connects from loopback, and it appends `X-Forwarded-For` (`node-zones.md`), so
 * a request it relayed is not local whoever sent it. An unknown socket address is not local.
 */
export function readsOnThisMachine(
  ipAddress: string | undefined,
  headers: Headers | undefined,
): boolean {
  if (ipAddress === undefined || !isLoopbackHost(ipAddress)) return false;
  return !['x-forwarded-for', 'forwarded', 'x-real-ip'].some(
    (name) => headers?.has(name) === true,
  );
}

/**
 * The broker's own health: the roster, the planes' occupancy and the limits they run under. The
 * whole snapshot goes to a reader on this machine and to an inner node over its lane; anyone else is
 * told only that the broker is alive and what release and edition it serves.
 */
export function healthService(input: {
  config: BrokerConfig;
  registry: Registry;
  audit: Audit;
  parts: WireParts;
  transportObservation: BrokerTransportObservation;
  projection: () => ApplicationStatus;
  presence: () => Presence[];
  protocolWindow?: ProtocolWindow;
  brokerVersion?: string;
  configSha256?: string | undefined;
}) {
  const { registry, audit, parts, transportObservation, projection } = input;
  let currentConfig = input.config;
  let currentConfigSha256 = input.configSha256;
  const protocolWindow = input.protocolWindow ?? DEFAULT_WIRE_PROTOCOL_WINDOW;
  const brokerVersion = input.brokerVersion ?? RELEASE_VERSION;
  const { fleet, streams, eventsRouter } = parts;
  const ok = () => audit.status().writeFailures === 0 && audit.status().dropped === 0;
  const snapshot = (): BrokerHealth => {
    const nodes = input.presence();
    return {
      ok: ok(),
      brokerVersion,
      protocol: protocolWindow,
      nodes,
      observingSince: registry.observingSince,
      transport: transportObservation.snapshot(),
      fleet: fleetStandingOf(nodes, brokerVersion),
      application: projection(),
      bundle: fleet.health(),
      audit: audit.status(),
      streams: streams.status(),
      events: {
        ...eventsRouter.status(),
        recent: eventsRouter.admissions(5, Date.now()),
      },
      topics: eventsRouter.topics(Date.now()),
      admission: {
        maxInflightPerNode: currentConfig.admission.maxInflightPerNode,
        maxCallsPerMinutePerNode: currentConfig.admission.maxCallsPerMinutePerNode,
        maxStreamsTotal: currentConfig.admission.maxStreamsTotal,
        maxStreamsPerCaller: currentConfig.admission.maxStreamsPerCaller,
        maxStreamsPerProducer: currentConfig.admission.maxStreamsPerProducer,
        maxStreamOpensPerMinute: currentConfig.admission.maxStreamOpensPerMinute,
        maxEventSubscriptionsTotal: currentConfig.admission.maxEventSubscriptionsTotal,
        maxEventSubscribesPerMinute: currentConfig.admission.maxEventSubscribesPerMinute,
      },
    };
  };
  const withheld = (): BrokerHealthWithheld => ({
    ok: ok(),
    withheld: true,
    brokerVersion,
    fleet: { latest: brokerVersion },
    bundle: { serial: fleet.health().serial },
  });
  return {
    snapshot,
    updateConfig(nextConfig: BrokerConfig, nextConfigSha256?: string): void {
      currentConfig = nextConfig;
      if (nextConfigSha256 !== undefined) currentConfigSha256 = nextConfigSha256;
    },
    service: implement(healthContract, {
      get: (ctx) =>
        readsOnThisMachine(ctx.ipAddress, ctx.req?.headers)
          ? {
              ...snapshot(),
              ...(currentConfigSha256 !== undefined && {
                configSha256: currentConfigSha256,
              }),
            }
          : withheld(),
    }),
  };
}
