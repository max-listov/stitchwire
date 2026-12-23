import type { BrokerHealth } from '../../../contracts/src/protocol/broker-health.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import type { Presence } from '../../../contracts/src/protocol/presence.ts';
import { behindBy } from '../../../contracts/src/protocol/release.ts';
import { RELEASE_VERSION } from '../release-version.ts';
import type { Registry, RegistryPresence } from './registry.ts';

type StrandedVersions = ReadonlyMap<string, { version: string; at: string }>;

function decoratePresence(
  entry: RegistryPresence,
  stranded: StrandedVersions,
  brokerVersion: string = RELEASE_VERSION,
): Presence {
  const strandedEntry = stranded.get(entry.nodeId);
  const version = entry.online
    ? entry.version
    : (strandedEntry?.version ?? entry.version);
  return {
    ...entry,
    version,
    behind: version === null ? null : behindBy(version, brokerVersion),
    // When we learned it: the admission for a live node, the refusal for a stranded one. A
    // build with no age attached is a verdict a reader cannot weigh — and a node upgraded and
    // repointed elsewhere would otherwise be reported behind forever.
    versionSeenAt: entry.online ? entry.since : (strandedEntry?.at ?? null),
  };
}

/**
 * How the broker answers "what is the fleet running" — one projection, three readers.
 *
 * They read `registry` and `stranded` and return a shape, so they stand apart from the socket
 * wiring and `/health`'s answer reads on its own.
 */
export const fleetPresence = (
  registry: Registry,
  stranded: StrandedVersions,
  brokerVersion: string = RELEASE_VERSION,
): Presence[] =>
  registry.presence().map((entry) => decoratePresence(entry, stranded, brokerVersion));

/** One registered node's decorated presence, or `undefined` when the id is not in the roster. */
export const nodePresence = (
  registry: Registry,
  stranded: StrandedVersions,
  nodeId: NodeId,
  brokerVersion: string = RELEASE_VERSION,
): Presence | undefined => {
  const entry = registry.presenceOf(nodeId);
  return entry === undefined
    ? undefined
    : decoratePresence(entry, stranded, brokerVersion);
};

/**
 * Every machine's build, in one answer, with the reference the broker itself defines, projected
 * from an already-computed presence list so snapshots carrying both `nodes` and `fleet` scan the
 * roster once.
 *
 * `latest` is this broker's own release and not a poll of anything: compatible `N` / `N-1` nodes
 * stay connected while their lag is classified here against this broker's release so lagging builds
 * remain visible until the rollout converges.
 *
 * A stranded node appears with the build it brought and `ok: false`: it asked, it was answered,
 * and the answer was no. That is a different fact from a node nobody has heard from, which is
 * absent from `stranded` and appears only through the roster as offline.
 */
export const fleetStandingOf = (
  nodes: readonly Presence[],
  brokerVersion: string = RELEASE_VERSION,
): BrokerHealth['fleet'] => {
  const machines = nodes.map((entry) => ({
    nodeId: entry.nodeId,
    online: entry.online,
    release: {
      // A build nobody has ever reported is not a build we can name.
      current: entry.version,
      // Confirmed only by being admitted. A refused node learned nothing, and a node that never
      // appeared learned nothing either — both say null rather than the fleet's version.
      latest: entry.online ? brokerVersion : null,
      latestAt: null,
      // Published for both states: an admitted node must not report `ok: true, checkedAt: null`
      // — "the last attempt succeeded, and there was no attempt".
      checkedAt: entry.versionSeenAt,
      ok: entry.online,
    },
    behind: entry.behind,
  }));
  return { latest: brokerVersion, latestAt: null, machines };
};
