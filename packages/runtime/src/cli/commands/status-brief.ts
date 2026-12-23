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
import { z } from 'zod';
import { compareVersions, SEMVER } from '../../../../contracts/src/protocol/release.ts';
import { readBrokerLiveness } from '../../../../local-client/src/broker-health.ts';
import { createNodeDefaultWireClient } from '../../../../local-client/src/client.ts';
import { WireClientError } from '../../../../local-client/src/errors.ts';
import { loadBrokerConfig, loadNodeConfig } from '../../config/io.ts';
import type { NodeConfig } from '../../config/node.ts';
import { paths } from '../../config/paths.ts';
import { RELEASE_VERSION } from '../../release-version.ts';
import { agentSocketPath } from '../door.ts';
import { out } from '../io.ts';

/** A broker across a region answers `/health` in well under a second; five keeps a slow TLS hop in. */
const BROKER_DEADLINE_MS = 5_000;
/** A process on this machine that has not answered in three seconds does not run. */
const LOCAL_DEADLINE_MS = 3_000;

const UpdateCeilingSchema = z.strictObject({
  /** The highest release this machine may be upgraded to now. */
  maxVersion: z.string().regex(SEMVER),
  reason: z.string().min(1),
});

const BrokerReadingSchema = z.strictObject({
  lane: z.string(),
  /** Null when the broker did not answer or did not state a release this scheme can rank. */
  version: z.string().nullable(),
  /** Why `version` is null; absent when the broker answered. */
  error: z.string().optional(),
});

const DaemonReadingSchema = z.strictObject({
  role: z.enum(['node', 'broker']),
  running: z.boolean(),
  /** The release the process runs, which differs from `version` until it restarts; null when stopped. */
  version: z.string().nullable(),
  /** Whether a node holds a lane to a broker; null for a broker and for a stopped node. */
  connected: z.boolean().nullable(),
});

export const BriefStatusSchema = z.strictObject({
  tool: z.literal('stitchwire'),
  /** The installed files. */
  version: z.string(),
  /** The running process; of two that differ, the one still behind. Null when none states a release. */
  daemonVersion: z.string().regex(SEMVER).nullable(),
  configured: z.boolean(),
  /** `running` only when every configured half answers. */
  daemonState: z.enum(['running', 'stopped', 'unconfigured', 'not-applicable']),
  /** Null when nothing limits an upgrade: a machine that is neither a node nor a broker yet. */
  update: UpdateCeilingSchema.nullable(),
  /** The configured halves of the wire on this machine and what each process answered. */
  daemons: z.array(DaemonReadingSchema),
  /** What each of the node's brokers answered, in configuration order. */
  brokers: z.array(BrokerReadingSchema),
});
type BriefStatus = z.infer<typeof BriefStatusSchema>;
type BrokerReading = z.infer<typeof BrokerReadingSchema>;
type DaemonReading = z.infer<typeof DaemonReadingSchema>;

/** The kind of a failure, never its message or cause: those may carry a URL. */
const kindOf = (error: unknown): string =>
  error instanceof WireClientError ? error.code : 'unknown';

async function readBroker(lane: NodeConfig['brokers'][number]): Promise<BrokerReading> {
  try {
    const { brokerVersion } = await readBrokerLiveness(lane.url, {
      timeoutMs: BROKER_DEADLINE_MS,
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

async function readNodeDaemon(): Promise<DaemonReading> {
  const stopped = {
    role: 'node',
    running: false,
    version: null,
    connected: null,
  } as const;
  try {
    const socketPath = agentSocketPath();
    if (!existsSync(socketPath)) return stopped;
    using wire = createNodeDefaultWireClient({ socketPath });
    const status = await wire.status({ signal: AbortSignal.timeout(LOCAL_DEADLINE_MS) });
    return {
      role: 'node',
      running: true,
      version: status.version,
      connected: status.connected,
    };
  } catch {
    // An unusable configuration, a dead socket and a silent agent are one answer here: it does not run.
    return stopped;
  }
}

async function readBrokerDaemon(): Promise<DaemonReading> {
  try {
    const { host, port } = loadBrokerConfig();
    // A broker bound to every interface is reached on its own machine through loopback.
    const local = host === '0.0.0.0' ? '127.0.0.1' : host === '::' ? '::1' : host;
    const url = `http://${local.includes(':') ? `[${local}]` : local}:${port}`;
    const { brokerVersion } = await readBrokerLiveness(url, {
      timeoutMs: LOCAL_DEADLINE_MS,
    });
    return { role: 'broker', running: true, version: brokerVersion, connected: null };
  } catch {
    return { role: 'broker', running: false, version: null, connected: null };
  }
}

async function readNodeBrokers(): Promise<BrokerReading[]> {
  let config: NodeConfig;
  try {
    config = loadNodeConfig();
  } catch {
    // No list is the honest answer: `brokerCeiling` then holds the version.
    return [];
  }
  return Promise.all(config.brokers.map(readBroker));
}

function oldestDaemon(daemons: readonly DaemonReading[]): string | null {
  const versions = daemons.flatMap(({ version }) =>
    version !== null && SEMVER.test(version) ? [version] : [],
  );
  return versions.sort(compareVersions)[0] ?? null;
}

async function briefStatus(): Promise<BriefStatus> {
  const isNode = existsSync(paths.nodeConfig);
  const isBroker = existsSync(paths.brokerConfig);
  const identity = {
    tool: 'stitchwire',
    version: RELEASE_VERSION,
    configured: isNode || isBroker,
  } as const;
  if (!identity.configured)
    return {
      ...identity,
      daemonVersion: null,
      daemonState: 'unconfigured',
      update: null,
      daemons: [],
      brokers: [],
    };

  const [daemons, brokers] = await Promise.all([
    Promise.all([
      ...(isNode ? [readNodeDaemon()] : []),
      ...(isBroker ? [readBrokerDaemon()] : []),
    ]),
    isNode ? readNodeBrokers() : [],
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
    daemons,
    brokers,
  };
}

/** Always exit 0: every state is an answer. Only a defect of this command ends any other way. */
export async function runBriefStatus(): Promise<number> {
  await out(`${JSON.stringify(BriefStatusSchema.parse(await briefStatus()))}\n`);
  return 0;
}
