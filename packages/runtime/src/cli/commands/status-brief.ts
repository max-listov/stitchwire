/**
 * `stitchwire status --brief --json`: one line that says what is installed here, whether it runs, and
 * how far it may be upgraded. It needs no credential and exits 0 in every state, because the reader
 * is an installer or a monitor that must learn "not configured" or "stopped" as an answer, never as
 * a failure of the question.
 *
 * The ceiling is this product's rule, so this product states it: a node never runs ahead of its
 * living brokers. At least one broker must answer with a rankable release; silent brokers (or ones
 * that state no release) do not block an upgrade while a living broker permits it, and are named so
 * the operator knows the node will stay connected through the remaining broker(s) if they return on
 * an older release. When no broker answers with a release, upgrades are refused.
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

interface BrokerCeilingDecision {
  readonly ceiling: z.infer<typeof UpdateCeilingSchema>;
  /** True when at least one broker answered with a rankable semver release. */
  readonly hasLivingBroker: boolean;
  /** Notice naming brokers that did not answer (or stated no release) alongside living ones. */
  readonly silentNotice: string | null;
}

function formatSilentBrokers(silent: readonly BrokerReading[]): string {
  return silent
    .map(({ lane, error }) => `broker ${lane} ${error ?? 'did not answer'}`)
    .join(', ');
}

/**
 * The ceiling the node's living brokers set: the oldest living broker that stated a rankable
 * release. Silent brokers (and brokers that state no release) are excluded from the ceiling while
 * at least one living broker answers, and named with what happens if they return on an older
 * release. When no broker answers with a release, the ceiling holds at this build's version.
 */
export function evaluateBrokerCeiling(
  readings: readonly BrokerReading[],
  currentVersion = RELEASE_VERSION,
): BrokerCeilingDecision {
  if (readings.length === 0) {
    return {
      ceiling: {
        maxVersion: currentVersion,
        reason: 'the brokers of this node are unknown',
      },
      hasLivingBroker: false,
      silentNotice: null,
    };
  }
  const living: Array<{ lane: string; version: string }> = [];
  const silent: BrokerReading[] = [];
  for (const reading of readings) {
    if (reading.version === null) silent.push(reading);
    else living.push({ lane: reading.lane, version: reading.version });
  }
  const [first, ...rest] = living;
  if (first === undefined) {
    return {
      ceiling: {
        maxVersion: currentVersion,
        reason: `${formatSilentBrokers(silent)}, and no broker answered with a release`,
      },
      hasLivingBroker: false,
      silentNotice: null,
    };
  }
  let oldest = first;
  for (const candidate of rest) {
    if (compareVersions(candidate.version, oldest.version) < 0) oldest = candidate;
  }
  const pronoun = silent.length === 1 ? 'it returns' : 'they return';
  const ref = silent.length === 1 ? 'it is' : 'they are';
  const silentNotice =
    silent.length === 0
      ? null
      : `${formatSilentBrokers(silent)}; if ${pronoun} on an older release, this node stays connected through the remaining broker(s) until ${ref} updated`;
  const reason =
    silentNotice === null
      ? `broker ${oldest.lane} runs ${oldest.version}, and a node never runs ahead of its brokers`
      : `broker ${oldest.lane} runs ${oldest.version}; ${silentNotice}`;
  return {
    ceiling: { maxVersion: oldest.version, reason },
    hasLivingBroker: true,
    silentNotice,
  };
}

function brokerCeiling(
  readings: readonly BrokerReading[],
): z.infer<typeof UpdateCeilingSchema> {
  return evaluateBrokerCeiling(readings).ceiling;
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
 * Why this build may not run on this node, or null: no broker answered with a release, or a living
 * broker is older. A machine with a broker is its operator's to upgrade, in an order only the
 * operator knows. When allowed with silent brokers present, calls `say` with the silent-broker
 * notice so the installer reports it.
 */
export async function aboveCeiling(say?: (line: string) => void): Promise<string | null> {
  if (!existsSync(paths.nodeConfig) || existsSync(paths.brokerConfig)) return null;
  const brokers = await readNodeBrokers();
  const { ceiling, hasLivingBroker, silentNotice } = evaluateBrokerCeiling(
    brokers,
    RELEASE_VERSION,
  );
  if (!hasLivingBroker) return ceiling.reason;
  if (compareVersions(RELEASE_VERSION, ceiling.maxVersion) > 0) {
    return `${ceiling.reason}; the highest version is ${ceiling.maxVersion}`;
  }
  if (silentNotice !== null) say?.(silentNotice);
  return null;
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
