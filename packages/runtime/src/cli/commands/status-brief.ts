/**
 * `stitchwire status --brief --json`: one line that says what is installed here, whether it runs, and
 * how far it may be upgraded. It needs no credential and exits 0 in every state, because the reader
 * is an installer or a monitor that must learn "not configured" or "stopped" as an answer, never as
 * a failure of the question.
 *
 * The ceiling is this product's rule, so this product states it: a node never runs ahead of its
 * brokers. A broker that does not answer, or does not state its release, could be the older one, so
 * the ceiling then stays at this build's own version: no upgrade.
 */

import { existsSync } from 'node:fs';
import type { ProductServer } from 'stitchkit/products';
import type { z } from 'zod';
import { compareVersions, SEMVER } from '../../../../contracts/src/protocol/release.ts';
import { readBrokerLiveness } from '../../../../local-client/src/broker-health.ts';
import { WireClientError } from '../../../../local-client/src/errors.ts';
import { loadNodeConfig } from '../../config/io.ts';
import type { NodeConfig } from '../../config/node.ts';
import { paths } from '../../config/paths.ts';
import { loadEffectiveBrokerConfig } from '../../config/settings.ts';
import { BUILD_INFO, RELEASE_VERSION } from '../../release-version.ts';
import { agentReading, brokerReading, readingNow } from '../../service/half.ts';
import { brokerFetch } from '../../transport/pinned.ts';
import { agentSocketPath } from '../door.ts';
import { out } from '../io.ts';
import type { CliStepRecorder } from '../step-outcome.ts';
import {
  type BriefStatus,
  BriefStatusSchema,
  type BrokerReading,
  type DaemonReading,
  type UpdateCeilingSchema,
} from './status-brief-schema.ts';

export { BriefStatusSchema };

/** A broker across a region answers `/health` in well under a second; five keeps a slow TLS hop in. */
const BROKER_DEADLINE_MS = 5_000;

/** The kind of a failure, never its message or cause: those may carry a URL. */
const kindOf = (error: unknown): string =>
  error instanceof WireClientError ? error.code : 'unknown';

async function readBroker(lane: NodeConfig['brokers'][number]): Promise<BrokerReading> {
  try {
    const { brokerVersion } = await readBrokerLiveness(lane.url, {
      timeoutMs: BROKER_DEADLINE_MS,
      fetch: brokerFetch(lane.certificate),
    });
    if (brokerVersion === null)
      return { lane: lane.id, version: null, error: 'states no release' };
    if (!SEMVER.test(brokerVersion))
      return {
        lane: lane.id,
        version: null,
        error: 'states a release that cannot be ranked',
      };
    return { lane: lane.id, version: brokerVersion };
  } catch (error) {
    return { lane: lane.id, version: null, error: `did not answer (${kindOf(error)})` };
  }
}

/** The ceiling the node's brokers set: the oldest of them, or this build when one of them is silent. */
function brokerCeiling(
  readings: readonly BrokerReading[],
): z.infer<typeof UpdateCeilingSchema> {
  let oldest: { lane: string; version: string } | null = null;
  for (const { lane, version, error } of readings) {
    if (version === null)
      return {
        maxVersion: RELEASE_VERSION,
        reason: `broker ${lane} ${error ?? 'did not answer'}, and a node never runs ahead of its brokers`,
      };
    if (oldest === null || compareVersions(version, oldest.version) < 0)
      oldest = { lane, version };
  }
  if (oldest === null)
    return {
      maxVersion: RELEASE_VERSION,
      reason: 'the brokers of this node are unknown',
    };
  return {
    maxVersion: oldest.version,
    reason: `broker ${oldest.lane} runs ${oldest.version}, and a node never runs ahead of its brokers`,
  };
}

const NODE = agentReading(agentSocketPath);
const BROKER = brokerReading(loadEffectiveBrokerConfig);

async function readDaemon(role: 'node' | 'broker'): Promise<DaemonReading> {
  const reading = await readingNow(role === 'node' ? NODE : BROKER);
  return reading === null
    ? { role, running: false, version: null, connected: null }
    : { role, running: true, ...reading };
}

/** Public origin and path of a broker address: never userinfo, query or fragment. */
function publicUrl(address: string): string | null {
  try {
    const { origin, protocol, host, pathname } = new URL(address);
    const root = origin === 'null' ? `${protocol}//${host}` : origin;
    return `${root}${pathname === '/' ? '' : pathname}`;
  } catch {
    return null;
  }
}

function readNodeConfigSilently(): NodeConfig | null {
  try {
    return loadNodeConfig();
  } catch {
    // Unreadable or invalid config is reported via `problem` without paths or parser text.
    return null;
  }
}

function brokerConfigReadable(): boolean {
  try {
    loadEffectiveBrokerConfig();
    return true;
  } catch {
    return false;
  }
}

function nodeServers(config: NodeConfig | null): ProductServer[] {
  if (config === null) return [];
  return config.brokers.map((lane) => ({
    name: lane.id,
    url: publicUrl(lane.url),
    key: lane.token.trim().length > 0 ? 'kept' : 'absent',
    selected: true,
  }));
}

async function readNodeBrokers(
  config: NodeConfig | null = readNodeConfigSilently(),
): Promise<BrokerReading[]> {
  if (config === null) return [];
  return Promise.all(config.brokers.map(readBroker));
}

function oldestDaemon(daemons: readonly DaemonReading[]): string | null {
  const versions = daemons.flatMap(({ version }) =>
    version !== null && SEMVER.test(version) ? [version] : [],
  );
  return versions.sort(compareVersions)[0] ?? null;
}

/**
 * Why this build may not run on this node, or null: some broker is older or does not say. A machine
 * with a broker is its operator's to upgrade, in an order only the operator knows.
 */
export async function aboveCeiling(): Promise<string | null> {
  if (!existsSync(paths.nodeConfig) || existsSync(paths.brokerConfig)) return null;
  const brokers = await readNodeBrokers();
  const { maxVersion, reason } = brokerCeiling(brokers);
  const isKnown = brokers.length > 0 && brokers.every(({ version }) => version !== null);
  if (!isKnown) return reason;
  return compareVersions(RELEASE_VERSION, maxVersion) > 0
    ? `${reason}; the highest version is ${maxVersion}`
    : null;
}

async function briefStatus(): Promise<BriefStatus> {
  const isNode = existsSync(paths.nodeConfig);
  const isBroker = existsSync(paths.brokerConfig);
  const identity = {
    tool: 'stitchwire',
    version: RELEASE_VERSION,
    configured: isNode || isBroker,
    build: BUILD_INFO,
  } as const;
  if (!identity.configured)
    return {
      ...identity,
      daemonVersion: null,
      daemonState: 'unconfigured',
      update: null,
      servers: [],
      problem: 'No node or broker is configured',
      daemons: [],
      brokers: [],
    };

  const nodeConfig = isNode ? readNodeConfigSilently() : null;
  const brokerOk = isBroker ? brokerConfigReadable() : true;
  const problem =
    isNode && nodeConfig === null
      ? 'The node configuration cannot be read'
      : isBroker && !brokerOk
        ? 'The broker configuration cannot be read'
        : undefined;

  const [daemons, brokers] = await Promise.all([
    Promise.all([
      ...(isNode ? [readDaemon('node')] : []),
      ...(isBroker ? [readDaemon('broker')] : []),
    ]),
    isNode ? readNodeBrokers(nodeConfig) : [],
  ]);
  return {
    ...identity,
    daemonVersion: oldestDaemon(daemons),
    daemonState: daemons.every((daemon) => daemon.running) ? 'running' : 'stopped',
    // Brokers go first in a fleet, in an order only its operator knows, so an unattended updater
    // holds here; the operator upgrades the broker itself.
    update: isBroker
      ? {
          maxVersion: RELEASE_VERSION,
          reason: 'this machine runs a broker, which its operator upgrades',
        }
      : brokerCeiling(brokers),
    servers: nodeServers(nodeConfig),
    ...(problem !== undefined && { problem }),
    daemons,
    brokers,
  };
}

/** Always exit 0: every state is an answer. Only a defect of this command ends any other way. */
export async function runBriefStatus(record?: CliStepRecorder): Promise<number> {
  const output = BriefStatusSchema.parse(await briefStatus());
  record?.({ state: 'succeeded', output });
  await out(`${JSON.stringify(output)}\n`);
  return 0;
}
