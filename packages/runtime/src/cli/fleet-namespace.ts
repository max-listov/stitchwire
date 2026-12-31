/**
 * `stitchwire fleet namespace <add|remove|list>` — single-command management of a node's
 * `serviceNamespaces` in the signed fleet manifest.
 *
 * Updates the manifest (when given or present beside `node.json` in `fleet/fleet-access.json`),
 * verifies it has not drifted behind `fleet.copy`, signs and installs the next fleet bundle
 * edition under the shared config lock, and reports exact convergence across the local node and
 * configured brokers without restarting unrelated services.
 */

import type { FleetBundle } from '../../../contracts/src/fleet/bundle.ts';
import {
  expandFleetSourceManifest,
  type FleetSourceManifest,
} from '../../../contracts/src/fleet/source-manifest.ts';
import { nowIso } from '../../../contracts/src/protocol/identity.ts';
import { createWireClient } from '../../../local-client/src/client.ts';
import { loadNodeConfig } from '../config/io.ts';
import type { NodeConfig } from '../config/node.ts';
import { paths } from '../config/paths.ts';
import { withConfigLock } from '../config/transaction.ts';
import {
  buildBundle,
  nextSerial,
  type OpenedBundle,
  openBundle,
  reduceBundle,
} from '../fleet/bundle.ts';
import { writeFileAtomic } from '../fleet/copy.ts';
import { publicKeyOf, readSigningKey } from '../fleet/signature.ts';
import { flagValue, positional } from './configuration.ts';
import {
  mutateServiceNamespace,
  openKeptBundle,
  resolveManifestSource,
} from './fleet-namespace-manifest.ts';
import { CliExitError, fail, out } from './io.ts';
import type { CliStepRecorder } from './step-outcome.ts';

export { mutateServiceNamespace };

const NAMESPACE_USAGE = `usage:
  stitchwire fleet namespace add <prefix> [--node <nodeId>] [--manifest <path>] [--id <key-id>] [--key <path>] [--config <node.json>] [--also <path>]... [--no-wait] [--timeout <ms>] [--json]
  stitchwire fleet namespace remove <prefix> [--node <nodeId>] [--manifest <path>] [--id <key-id>] [--key <path>] [--config <node.json>] [--also <path>]... [--no-wait] [--timeout <ms>] [--json]
  stitchwire fleet namespace list [--node <nodeId> | --all] [--manifest <path>] [--config <node.json>] [--json]`;

function resolveSigningKeyId(
  explicitId: string | undefined,
  kept: OpenedBundle | null,
  fleet: NonNullable<NodeConfig['fleet']>,
): string {
  if (explicitId !== undefined) return explicitId;
  if (kept?.signer !== undefined) return kept.signer;
  if (fleet.trust.length === 1 && fleet.trust[0] !== undefined) return fleet.trust[0].id;
  fail(
    'missing --id <key-id>: multiple keys exist in fleet.trust and no kept bundle names a signer',
  );
}

interface ConvergenceOutcome {
  readonly converged: boolean;
  readonly brokersConverged: boolean;
  readonly acceptedBy: readonly string[];
  readonly pending: readonly string[];
  readonly notChecked: readonly string[];
  readonly detail: string;
}

async function waitForConvergence(input: {
  readonly socketPath: string;
  readonly serial: number;
  readonly localNodeId: string;
  readonly targetNodeId: string;
  readonly configuredBrokers: readonly string[];
  readonly operation: 'add' | 'remove';
  readonly prefix: string;
  readonly timeoutMs: number;
}): Promise<ConvergenceOutcome> {
  const client = createWireClient({
    socketPath: input.socketPath,
    openTimeoutMs: Math.min(2_000, input.timeoutMs),
  });
  const deadline = Date.now() + input.timeoutMs;
  const isRemoteTarget = input.targetNodeId !== input.localNodeId;
  const notChecked = isRemoteTarget ? [input.targetNodeId] : [];
  let lastAccepted: string[] = [];
  let lastPending: string[] = [
    input.localNodeId,
    ...input.configuredBrokers.map((id) => `broker:${id}`),
  ];
  let lastDetail = 'waiting for agent to apply bundle';
  let sawAgent = false;
  try {
    while (Date.now() < deadline) {
      let status: Awaited<ReturnType<typeof client.status>>;
      try {
        status = await client.status();
        sawAgent = true;
      } catch (error) {
        if (sawAgent) {
          // Agent is in the middle of an in-process `runReloaded` cycle; keep polling until it returns.
          lastDetail = 'waiting for agent reload to complete';
          await new Promise((resolve) => setTimeout(resolve, 150));
          continue;
        }
        return {
          converged: false,
          brokersConverged: false,
          acceptedBy: [],
          pending: lastPending,
          notChecked,
          detail: `local agent is not reachable at ${input.socketPath} (${error instanceof Error ? error.message : String(error)}); edition ${input.serial} is kept and will apply on start`,
        };
      }
      const serialReached = (status.bundle.serial ?? 0) >= input.serial;
      const aligned = status.bundle.config === 'aligned';
      const namespaceMatches = isRemoteTarget
        ? true
        : input.operation === 'add'
          ? status.services.namespaces.includes(input.prefix)
          : !status.services.namespaces.includes(input.prefix);
      const localAccepted = serialReached && aligned && namespaceMatches;

      const laneSerials = new Map(
        status.bundle.lanes.map((lane) => [lane.lane, lane.serial ?? 0]),
      );
      const connectedLaneIds = new Set(
        status.lanes.filter((lane) => lane.connected).map((lane) => lane.id),
      );
      const brokerIds =
        input.configuredBrokers.length > 0
          ? input.configuredBrokers
          : status.lanes.map((lane) => lane.id);
      const brokersAligned: string[] = [];
      const brokersPending: string[] = [];
      for (const laneId of brokerIds) {
        const connected = connectedLaneIds.has(laneId);
        const laneSerial = laneSerials.get(laneId) ?? 0;
        if (connected && laneSerial >= input.serial) {
          brokersAligned.push(`broker:${laneId}`);
        } else {
          brokersPending.push(`broker:${laneId}`);
        }
      }

      lastAccepted = [...(localAccepted ? [input.localNodeId] : []), ...brokersAligned];
      lastPending = [...(localAccepted ? [] : [input.localNodeId]), ...brokersPending];

      const brokersReady = brokersAligned.length > 0 && brokersPending.length === 0;
      if (localAccepted && brokersReady) {
        if (isRemoteTarget) {
          return {
            converged: false,
            brokersConverged: true,
            acceptedBy: lastAccepted,
            pending: [],
            notChecked,
            detail: `edition ${input.serial} accepted by ${lastAccepted.join(', ')}; remote node ${input.targetNodeId} was not checked`,
          };
        }
        return {
          converged: true,
          brokersConverged: true,
          acceptedBy: lastAccepted,
          pending: [],
          notChecked: [],
          detail: `converged on edition ${status.bundle.serial} (accepted by ${lastAccepted.join(', ')})`,
        };
      }
      lastDetail = `accepted=[${lastAccepted.join(', ') || 'none'}] pending=[${lastPending.join(', ') || 'none'}]${notChecked.length > 0 ? ` notChecked=[${notChecked.join(', ')}]` : ''}`;
      await new Promise((resolve) => setTimeout(resolve, 150));
    }
    return {
      converged: false,
      brokersConverged: false,
      acceptedBy: lastAccepted,
      pending: lastPending,
      notChecked,
      detail: `edition ${input.serial} kept, did not converge within ${input.timeoutMs}ms (${lastDetail})`,
    };
  } finally {
    client.close();
  }
}

export async function runFleetNamespace(
  argv: string[],
  record?: CliStepRecorder,
): Promise<number> {
  const action = argv[0];
  const rest = argv.slice(1);
  const json = rest.includes('--json');
  const configPath = flagValue(rest, '--config') ?? paths.nodeConfig;
  const manifestFlag = flagValue(rest, '--manifest');

  if (action === 'list') {
    const config = loadNodeConfig(configPath);
    if (config.fleet === undefined && manifestFlag === undefined)
      fail(`${configPath} has no "fleet" section and no --manifest was provided`);
    const kept = config.fleet === undefined ? null : openKeptBundle(config.fleet);
    const { manifest } = resolveManifestSource(manifestFlag, configPath, kept);
    const all = rest.includes('--all');
    const targetNode = flagValue(rest, '--node') ?? config.nodeId;
    if (all) {
      await out(
        json
          ? `${JSON.stringify(manifest.serviceNamespaces, null, 2)}\n`
          : `${
              Object.entries(manifest.serviceNamespaces)
                .map(([node, prefixes]) => `${node}: ${prefixes.join(', ')}`)
                .join('\n') || '(no service namespaces declared)'
            }\n`,
      );
      return 0;
    }
    const prefixes = manifest.serviceNamespaces[targetNode] ?? [];
    await out(
      json
        ? `${JSON.stringify({ node: targetNode, namespaces: prefixes }, null, 2)}\n`
        : `${prefixes.length > 0 ? prefixes.join('\n') : `(no service namespaces for ${targetNode})`}\n`,
    );
    return 0;
  }

  if (action !== 'add' && action !== 'remove') fail(NAMESPACE_USAGE);
  const prefix = positional(rest)[0];
  if (prefix === undefined) fail(NAMESPACE_USAGE);

  const noWait = rest.includes('--no-wait');
  const timeoutFlag = flagValue(rest, '--timeout');
  const timeoutMs = timeoutFlag === undefined ? 20_000 : Number(timeoutFlag);
  if (!Number.isFinite(timeoutMs) || timeoutMs < 100 || timeoutMs > 300_000)
    fail('--timeout expects milliseconds between 100 and 300000');

  const config = loadNodeConfig(configPath);
  if (config.fleet === undefined)
    fail(
      `${configPath} has no "fleet" section: add fleet.trust with the keys this node accepts a bundle from`,
    );
  const fleet = config.fleet;
  const targetNode = flagValue(rest, '--node') ?? config.nodeId;
  const explicitKeyId = flagValue(rest, '--id');
  const keyPath = flagValue(rest, '--key') ?? paths.fleetSigningKey;
  const also = rest.filter(
    (entry, index) => rest[index - 1] === '--also' && !entry.startsWith('--'),
  );

  type MutationCommit =
    | { readonly status: 'unchanged'; readonly serial: number | null }
    | {
        readonly status: 'published';
        readonly serial: number;
        readonly manifestPath: string | null;
      };

  let commit: MutationCommit;
  try {
    // Hold the shared config lock on `fleet.copy` across read, drift check, sign and atomic
    // writes so concurrent namespace or fleet updates cannot lose an edition.
    commit = await withConfigLock(fleet.copy, () => {
      const kept = openKeptBundle(fleet);
      const { manifest: currentManifest, manifestPath } = resolveManifestSource(
        manifestFlag,
        configPath,
        kept,
      );

      let mutated: { readonly changed: boolean; readonly manifest: FleetSourceManifest };
      try {
        mutated = mutateServiceNamespace(currentManifest, action, targetNode, prefix);
      } catch (error) {
        fail(
          error instanceof Error ? error.message : String(error),
          'NAMESPACE_REFUSED',
          'refused',
        );
      }

      if (!mutated.changed) {
        return { status: 'unchanged' as const, serial: kept?.serial ?? null };
      }

      const keyId = resolveSigningKeyId(explicitKeyId, kept, fleet);
      const privateKeyPem = readSigningKey(keyPath);
      const serial = nextSerial(kept?.serial ?? null);
      const bundle: FleetBundle = buildBundle({
        manifest: expandFleetSourceManifest(mutated.manifest),
        serial,
        issuedAt: nowIso(),
        keyId,
        privateKeyPem,
      });
      const selfCheck = openBundle(
        bundle,
        [{ id: keyId, publicKey: publicKeyOf(privateKeyPem) }],
        { requireFull: true },
      );
      if (!selfCheck.ok)
        fail(`the bundle just signed does not verify: ${selfCheck.detail}`);
      const trustCheck = openBundle(bundle, fleet.trust, { requireFull: false });
      if (!trustCheck.ok)
        fail(`signed bundle is not accepted by fleet.trust: ${trustCheck.detail}`);
      const reduced = reduceBundle(trustCheck.opened, config.nodeId);
      if (reduced === null)
        fail(`edition ${bundle.serial} has no part for ${config.nodeId}`);

      if (manifestPath !== null) {
        writeFileAtomic(manifestPath, `${JSON.stringify(mutated.manifest, null, 2)}\n`);
      }
      for (const path of also) {
        writeFileAtomic(path, `${JSON.stringify(bundle, null, 2)}\n`);
      }
      writeFileAtomic(fleet.copy, `${JSON.stringify(reduced, null, 2)}\n`);
      return { status: 'published' as const, serial: bundle.serial, manifestPath };
    });
  } catch (error) {
    if (error instanceof CliExitError) throw error;
    fail(
      `fleet bundle lock busy or unavailable (${error instanceof Error ? error.message : String(error)})`,
      'LOCK_BUSY',
      'refused',
    );
  }

  if (commit.status === 'unchanged') {
    const summary = {
      status: 'unchanged' as const,
      action,
      node: targetNode,
      prefix,
      serial: commit.serial,
    };
    await out(
      json
        ? `${JSON.stringify(summary, null, 2)}\n`
        : `${targetNode} already ${action === 'add' ? 'has' : 'lacks'} service namespace ${prefix}\n`,
    );
    record?.({ state: 'succeeded', output: summary });
    return 0;
  }

  const convergence: ConvergenceOutcome = noWait
    ? {
        converged: false,
        brokersConverged: false,
        acceptedBy: [],
        pending: [],
        notChecked: [
          targetNode,
          ...config.brokers.map((broker) => `broker:${broker.id}`),
        ],
        detail: `edition ${commit.serial} written to ${fleet.copy} (--no-wait)`,
      }
    : await waitForConvergence({
        socketPath: config.agentSocket,
        serial: commit.serial,
        localNodeId: config.nodeId,
        targetNodeId: targetNode,
        configuredBrokers: config.brokers.map((broker) => broker.id),
        operation: action,
        prefix,
        timeoutMs,
      });

  const summary = {
    status: 'published' as const,
    action,
    node: targetNode,
    prefix,
    serial: commit.serial,
    manifestPath: commit.manifestPath,
    converged: convergence.converged,
    acceptedBy: convergence.acceptedBy,
    pending: convergence.pending,
    notChecked: convergence.notChecked,
    detail: convergence.detail,
  };
  await out(
    json
      ? `${JSON.stringify(summary, null, 2)}\n`
      : `${action === 'add' ? 'added' : 'removed'} ${prefix} for ${targetNode} (edition ${commit.serial}): ${convergence.detail}\n`,
  );
  const ok =
    noWait ||
    convergence.converged ||
    (targetNode !== config.nodeId && convergence.brokersConverged);
  record?.(
    ok
      ? { state: 'succeeded', output: summary }
      : { state: 'failed', code: 'CONVERGENCE_INCOMPLETE', output: summary },
  );
  return ok ? 0 : 1;
}
