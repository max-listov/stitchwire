import { homedir, networkInterfaces } from 'node:os';
import { join } from 'node:path';
import { paths } from '../config/paths.ts';
import { RELEASE_VERSION } from '../release-version.ts';
import type { Half, HalfRole } from '../service/half.ts';
import { assertInstalledProgram, halfToInstall } from '../service/here.ts';

/** The machine a step works on: its files, its addresses and how a half of the wire runs there. */
export type ConnectPlace = {
  readonly version: string;
  readonly platform: 'darwin' | 'linux';
  readonly home: string;
  readonly files: Readonly<
    Record<
      | 'nodeConfig'
      | 'nodeCopy'
      | 'brokerConfig'
      | 'brokerCopy'
      | 'agentSocket'
      | 'audit'
      | 'fleetKey'
      | 'certificate'
      | 'certificateKey',
      string
    >
  >;
  /** Ports a broker may take here, the first free one. */
  readonly ports: readonly number[];
  /** Where the other machines may find this one, the likelier address first. */
  addresses(): string[];
  /** Refuses when no half could run here, before a file is written. */
  assertRunnable(): void;
  /** Runs a half from its configuration, or leaves the one that already runs this release. */
  run(role: HalfRole): Promise<Pick<Half, 'read' | 'program'>>;
};

/** Addresses another machine could dial. A link-local one means nothing without its interface. */
function reachableAddresses(): string[] {
  const found = Object.values(networkInterfaces())
    .flatMap((entries) => entries ?? [])
    .filter(
      ({ internal, address }) => !internal && !/^(fe80:|169\.254\.)/i.test(address),
    );
  const of = (family: 'IPv4' | 'IPv6') =>
    found.filter((entry) => entry.family === family).map(({ address }) => address);
  return [...new Set([...of('IPv4'), ...of('IPv6')])];
}

/** The port of a broker by default, and the ones after it for a machine where another program has it. */
const BROKER_PORTS = Array.from({ length: 10 }, (_, index) => 8790 + index);

export function thisPlace(): ConnectPlace {
  if (process.platform !== 'darwin' && process.platform !== 'linux')
    throw new Error('StitchWire connects machines with macOS and Linux');
  const own = (name: string) => join(paths.configDir, name);
  return {
    version: RELEASE_VERSION,
    platform: process.platform,
    home: homedir(),
    files: {
      nodeConfig: paths.nodeConfig,
      nodeCopy: paths.fleetCopy,
      brokerConfig: paths.brokerConfig,
      brokerCopy: paths.brokerFleetCopy,
      agentSocket: paths.agentSocket,
      audit: paths.audit,
      fleetKey: own('connected-fleet.key'),
      certificate: own('broker-tls.crt'),
      certificateKey: own('broker-tls.key'),
    },
    ports: BROKER_PORTS,
    addresses: reachableAddresses,
    assertRunnable: assertInstalledProgram,
    async run(role) {
      const half = await halfToInstall(role);
      await half.install();
      return half;
    },
  };
}
