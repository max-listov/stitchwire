import { createBoundedAdmission } from 'stitchkit/application';
import { MAX_DEVICES } from '../../../contracts/src/device/contracts.ts';
import { FleetOfferSchema } from '../../../contracts/src/fleet/bundle.ts';
import { CancelSchema, ResultSchema } from '../../../contracts/src/protocol/rpc.ts';
import type { BrokerConfig } from '../config/broker.ts';
import { sshGrantsFor } from '../fleet/projection.ts';
import type { SelfReload } from '../fleet/reconcile.ts';
import { ServiceRouter } from '../service/broker.ts';
import { ServiceGrantRegistry } from '../service/grant-registry.ts';
import type { Audit } from './audit.ts';
import { CommandRouter } from './commands.ts';
import type { DeviceRegistry } from './devices.ts';
import { EventRouter, type EventSink } from './events.ts';
import { FleetKeeper } from './fleet-keeper.ts';
import { PeerProbes } from './peer-probes.ts';
import type { Registry } from './registry.ts';
import {
  type SshAcceptTarget,
  serviceSink,
  sshSink,
  streamSink,
  type WireRealtime,
} from './sinks.ts';
import { SshRouter } from './ssh.ts';
import { StreamRouter } from './streams.ts';

type EventDelivery = Parameters<EventSink['deliver']>[1];
type EventAcknowledge = Parameters<EventSink['deliver']>[2];

/** The socket a node's event deliveries leave through, registered while that node is connected. */
type EventDeliveryTarget = (
  delivery: EventDelivery,
  acknowledge: EventAcknowledge,
) => void;

/**
 * Every router and keeper the wire is made of, each given the sink that owns its socket. The
 * routers decide; the connection (`wire-connection.ts`) only hands them what a node said.
 */
export function createWireParts(input: {
  config: BrokerConfig;
  registry: Registry;
  devices: DeviceRegistry;
  realtime: WireRealtime;
  audit: Audit;
  configPath: string | undefined;
  reload: SelfReload | undefined;
}) {
  const { config, registry, devices, realtime, audit } = input;
  /** Everyone who may call a service: the roster, and the devices its nodes let in. */
  const serviceCallers = config.nodes.length + MAX_DEVICES;

  /** One bounded admission keyed by the finite authenticated roster. */
  const declaredNodes = Math.max(1, config.nodes.length);
  const calls = createBoundedAdmission({
    policy: {
      // The global ceiling is the maximum aggregate permitted by the per-node roster bounds.
      global: {
        maxConcurrent: config.admission.maxInflightPerNode * declaredNodes,
        rate: {
          limit: config.admission.maxCallsPerMinutePerNode * declaredNodes,
          intervalMs: 60_000,
        },
      },
      perKey: {
        maxKeys: declaredNodes,
        maxConcurrent: config.admission.maxInflightPerNode,
        rate: { limit: config.admission.maxCallsPerMinutePerNode, intervalMs: 60_000 },
      },
    },
  });

  const peers = new PeerProbes((socketId, event, reply) => {
    if (event === 'echo') realtime.to(socketId).emit('peer:echo', { id: reply.id });
    else realtime.to(socketId).emit('peer:result', reply);
  });

  const streams = new StreamRouter(
    config.admission,
    streamSink(realtime, audit, registry),
    serviceCallers,
  );

  const sshAcceptTargets = new Map<string, SshAcceptTarget>();
  const ssh = new SshRouter(
    config.admission,
    sshSink(realtime, audit, sshAcceptTargets),
    declaredNodes,
  );

  const eventTargets = new Map<string, EventDeliveryTarget>();
  const eventsRouter = new EventRouter(config, {
    deliver: (socketId, delivery, acknowledge) => {
      const target = eventTargets.get(socketId);
      if (target === undefined) {
        acknowledge({
          accepted: false,
          refusal: 'none',
          detail: 'subscriber socket is gone',
        });
      } else target(delivery, acknowledge);
    },
  });

  const commands = new CommandRouter(audit, {
    cancel: (socketId, cancel) =>
      realtime.to(socketId).emit('rpc:cancel', CancelSchema.parse(cancel)),
    result: (socketId, result) =>
      realtime.to(socketId).emit('rpc:result', ResultSchema.parse(result)),
  });

  const fleetRoster = new Set(config.nodes.map((node) => node.id));
  const fleet = new FleetKeeper(
    config.fleet,
    config,
    input.configPath,
    input.reload,
    (event) => audit.write(event),
    (serial) => realtime.emit('fleet:offer', FleetOfferSchema.parse({ serial })),
    (opened) => {
      if (opened.manifest === null) return;
      registry.replaceSshGrants(sshGrantsFor(opened.manifest, fleetRoster));
      ssh.revokeDisallowed((caller, target) => registry.mayOpenSsh(caller, target));
    },
  );
  fleet.start();

  const serviceGrants = new ServiceGrantRegistry(config, (node) =>
    registry.isOuter(node),
  );
  const serviceRouter = new ServiceRouter(
    () => serviceGrants.grants(),
    serviceSink(realtime, audit, registry),
    (node) => registry.outerRefusal(node, 'call a service'),
    {
      maxServiceCallsTotal: config.admission.maxServiceCallsTotal,
      maxServiceCallsPerCaller: config.admission.maxServiceCallsPerCaller,
      declaredNodes: serviceCallers,
    },
    (device) => devices.nodesOf(device),
    (device) => devices.permissionsOf(device),
  );

  return {
    calls,
    peers,
    streams,
    ssh,
    sshAcceptTargets,
    eventTargets,
    eventsRouter,
    commands,
    fleet,
    serviceGrants,
    serviceRouter,
    /** The wire's stop-admission step: every router and keeper stops taking work. */
    stopAdmission(): void {
      fleet.stop();
      serviceRouter.stop();
      calls.stopAdmission();
      commands.stop();
      streams.stop();
      ssh.stop();
      eventsRouter.stop();
      peers.stop();
      devices.flush();
    },
  };
}

export type WireParts = ReturnType<typeof createWireParts>;
