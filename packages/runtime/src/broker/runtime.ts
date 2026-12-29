import { readFileSync } from 'node:fs';
import type { ApplicationStatus } from '../../../contracts/src/door/status.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import {
  DEFAULT_WIRE_PROTOCOL_WINDOW,
  type ProtocolWindow,
  ProtocolWindowSchema,
} from '../../../contracts/src/protocol/protocol-version.ts';
import type { BrokerConfig } from '../config/broker.ts';
import type { SelfReload } from '../fleet/reconcile.ts';
import { RELEASE_VERSION } from '../release-version.ts';
import type { Audit } from './audit.ts';
import { startBrokerApplication } from './broker-application.ts';
import type { BrokerHandle } from './contracts.ts';
import { DeviceRegistry, devicesPath, listenedAddresses } from './devices.ts';
import type { StrandedNodes } from './handshake.ts';
import { fleetPresence, nodePresence } from './health.ts';
import { Registry } from './registry.ts';
import type { BrokerTransportObservation } from './transport-observation.ts';
import { bindConnections } from './wire-connection.ts';
import { healthService } from './wire-health.ts';
import { createWireParts } from './wire-parts.ts';
import { openWireSocket } from './wire-socket.ts';

interface BrokerStartOptions {
  /** The file this configuration was read from; the fleet bundle rewrites its tables there. */
  configPath?: string;
  /** The digest of the bytes that were loaded from it. */
  configSha256?: string;
  /** Restart from that file; asked for after a rewrite changed what this broker runs. */
  reload?: SelfReload;
  /** Supported wire protocol window (`[min, current]`); injectable for rolling-upgrade tests. */
  protocolWindow?: ProtocolWindow;
  /** Effective broker release version; defaults to `RELEASE_VERSION` (injectable for mixed-release tests). */
  brokerVersion?: string;
}

export async function startBroker(
  config: BrokerConfig,
  options: BrokerStartOptions = {},
): Promise<BrokerHandle> {
  const protocolWindow =
    options.protocolWindow === undefined
      ? DEFAULT_WIRE_PROTOCOL_WINDOW
      : ProtocolWindowSchema.parse(options.protocolWindow);
  const brokerVersion = options.brokerVersion ?? RELEASE_VERSION;
  const registry = new Registry(config);
  const stranded: StrandedNodes = new Map();

  /**
   * Everything the wire is made of, built inside the resource that owns it. The kernel starts it
   * only after the audit writer is up, which is the one ordering that matters here: a broker that
   * can admit a call before it can record one is a broker whose log has a hole at exactly the
   * moment something went wrong.
   */
  const buildWire = async (
    audit: Audit,
    transportObservation: BrokerTransportObservation,
    projection: () => ApplicationStatus,
  ) => {
    const devices = new DeviceRegistry(devicesPath(config), audit, (node) =>
      registry.isInner(node),
    );
    const { socket, realtime } = await openWireSocket(
      config,
      registry,
      devices,
      stranded,
      audit,
      protocolWindow,
      brokerVersion,
    );
    const parts = createWireParts({
      config,
      registry,
      devices,
      realtime,
      audit,
      configPath: options.configPath,
      reload: options.reload,
    });
    const health = healthService({
      config,
      registry,
      audit,
      parts,
      transportObservation,
      projection,
      presence,
      protocolWindow,
      brokerVersion,
      configSha256: options.configSha256,
    });
    bindConnections({
      realtime,
      registry,
      devices,
      listens: () => listenedAddresses(config),
      audit,
      parts,
      transportObservation,
      presence,
      presenceOf,
      health: health.snapshot,
      brokerVersion,
      protocolWindow,
    });
    return {
      serverOptions: {
        services: [health.service],
        socket,
        port: config.port,
        hostname: config.host,
        ...(config.tls && {
          bun: {
            tls: {
              cert: readFileSync(config.tls.certificate, 'utf8'),
              key: readFileSync(config.tls.key, 'utf8'),
            },
          },
        }),
      },
      stopAdmission: parts.stopAdmission,
    };
  };

  /**
   * The roster, with what the broker knows about builds folded in — one source, three readers.
   *
   * A node refused over its version is registered (an unregistered id never reaches the version
   * check), so it is already in the roster as offline; what the plain roster loses is the build it
   * brought. Putting it back here means `nodes:list`, `/health.nodes` and the fleet aggregate all
   * answer the same thing, instead of three views that agree until they do not.
   */
  const presence = () => fleetPresence(registry, stranded, brokerVersion);
  const presenceOf = (nodeId: NodeId) =>
    nodePresence(registry, stranded, nodeId, brokerVersion);

  return startBrokerApplication(config, buildWire);
}
