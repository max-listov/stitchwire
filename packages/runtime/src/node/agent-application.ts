import { rmdirSync } from 'node:fs';
import { userInfo } from 'node:os';
import { dirname } from 'node:path';
import {
  type ApplicationShutdownOptions,
  createApplication,
  defineManagedResource,
  managedServerResource,
  projectApplicationStatus,
} from 'stitchkit/application';
import { programFolders } from 'stitchkit/program';
import { createServer, implement } from 'stitchkit/server';
import {
  localContract,
  toLocalResult,
} from '../../../contracts/src/door/local-contract.ts';
import { applicationStatus } from '../application-status.ts';
import { type Audit, createAudit } from '../broker/audit.ts';
import { ensureStateDir } from '../config/io.ts';
import type { NodeConfig } from '../config/node.ts';
import type { SelfReload } from '../fleet/reconcile.ts';
import { wireLogger } from '../logger.ts';
import { createLocalServiceRoute } from '../service/local.ts';
import { ServiceTraceJournalEventSchema, serviceTrace } from '../service/trace.ts';
import type { Agent, AgentHandle, ConfigOrigin, LaneHealth } from './agent-contract.ts';
import { createEventDoorService } from './event-local.ts';
import { createAgent } from './multi-home-agent.ts';
import {
  PublicationTraceJournalEventSchema,
  publicationTrace,
} from './publication-trace.ts';
import { createStreamDoorService } from './stream-local.ts';
export interface StartAgentOptions {
  /**
   * Explicit legacy compatibility door path for tests. On Linux machine installations (`euid === 0`
   * serving `/var/lib/stitchwire/state/agent.sock`), this defaults to `<home>/.local/state/stitchwire/agent.sock`
   * for one release so pre-0.68 `@stitchwire/client` binaries keep reaching the agent without
   * `STITCHWIRE_AGENT_SOCKET` or `/etc/environment`.
   */
  readonly legacyAgentSocket?: string | null;
}

/**
 * Resolves the one-release compatibility door socket path for pre-0.68 `@stitchwire/client`
 * consumers on Linux machine installations, or `undefined` when none is needed.
 */
export function legacyAgentDoorPath(
  agentSocket: string,
  options: {
    readonly platform?: NodeJS.Platform;
    readonly euid?: number;
    readonly accountHome?: string;
    readonly explicit?: string | null;
  } = {},
): string | undefined {
  if (options.explicit !== undefined) {
    return options.explicit !== null && options.explicit !== agentSocket
      ? options.explicit
      : undefined;
  }
  const platform = options.platform ?? process.platform;
  if (platform !== 'linux') return undefined;
  const euid = options.euid ?? process.geteuid?.();
  if (euid !== 0) return undefined;
  const machineSocket = programFolders({
    name: 'stitchwire',
    kind: 'machine',
  }).socket('agent.sock');
  if (agentSocket !== machineSocket) return undefined;
  let accountHome = options.accountHome;
  if (accountHome === undefined) {
    try {
      accountHome = userInfo().homedir;
    } catch {
      return undefined;
    }
  }
  const legacy = programFolders({
    name: 'stitchwire',
    kind: 'user',
    root: accountHome,
  }).socket('agent.sock');
  return legacy === agentSocket ? undefined : legacy;
}

export async function startAgent(
  config: NodeConfig,
  origin?: ConfigOrigin,
  /** Restart from the configuration file; the fleet bundle asks for it after rewriting that file. */
  reload?: SelfReload,
  options?: StartAgentOptions,
): Promise<AgentHandle> {
  // This resource owns the handle, including cleanup after a partially failed start.
  let agent: Agent | undefined;
  let reportLaneHealth: ((health: LaneHealth) => void) | undefined;
  let laneHealth: LaneHealth = { connected: 0, total: config.brokers.length };
  let startupComplete = false;
  let publicationAudit: Audit | undefined;
  let serviceAudit: Audit | undefined;
  let reportServiceAuditHealth: (healthy: boolean) => void = () => {};
  let reportAuditHealth: (healthy: boolean) => void = () => {};

  const publicationAuditResource = defineManagedResource({
    id: 'publication-audit',
    start: async (context) => {
      // 2048 queued frames with lossless per-publication batching absorbs publish bursts without drops.
      publicationAudit = await createAudit(
        `${config.agentSocket}.publication-audit.jsonl`,
        2048,
        {
          maxBytes: 8 * 1024 * 1024,
          keep: 2,
        },
        PublicationTraceJournalEventSchema,
      );
      reportAuditHealth = (healthy) =>
        context.reportHealth(healthy ? 'healthy' : 'unhealthy');
      return {
        value: {
          audit: publicationAudit,
          trace: publicationTrace(publicationAudit, config.nodeId),
        },
      };
    },
    close: async () => {
      await publicationAudit?.flush();
      await publicationAudit?.close();
    },
  });

  const serviceAuditResource = defineManagedResource({
    id: 'service-audit',
    start: async (context) => {
      // 2048 queued frames with lossless per-trace batching absorbs concurrent RPC bursts without drops.
      serviceAudit = await createAudit(
        `${config.agentSocket}.service-audit.jsonl`,
        2048,
        {
          maxBytes: 8 * 1024 * 1024,
          keep: 2,
        },
        ServiceTraceJournalEventSchema,
      );
      reportServiceAuditHealth = (healthy) =>
        context.reportHealth(healthy ? 'healthy' : 'unhealthy');
      return {
        value: {
          audit: serviceAudit,
          trace: serviceTrace(serviceAudit, config.nodeId),
        },
      };
    },
    close: async () => {
      await serviceAudit?.flush();
      await serviceAudit?.close();
    },
  });

  const lanesResource = defineManagedResource({
    id: 'lanes',
    dependsOn: [publicationAuditResource, serviceAuditResource],
    start: (context) => {
      reportLaneHealth = ({ connected, total }) => {
        context.reportHealth(
          connected === 0 ? 'unhealthy' : connected < total ? 'degraded' : 'healthy',
        );
      };
      const publication = context.use(publicationAuditResource);
      const service = context.use(serviceAuditResource);
      agent = createAgent(
        config,
        origin,
        (health) => {
          laneHealth = health;
          // Dialer readiness does not require an online broker. Report connectivity only
          // after startup so an offline node can still serve its local status door.
          if (startupComplete) reportLaneHealth?.(health);
        },
        publication.trace,
        reload,
        service.trace,
      );
      return { value: agent };
    },
    close: async () => {
      await agent?.stop();
    },
  });

  const projection = () =>
    applicationStatus(projectApplicationStatus(application.getSnapshot()));

  const doorResource = defineManagedResource({
    id: 'door',
    dependsOn: [lanesResource, publicationAuditResource, serviceAuditResource],
    start: (context) => {
      const node = context.use(lanesResource);
      const publication = context.use(publicationAuditResource);
      const serviceAuditState = context.use(serviceAuditResource);
      const service = implement(localContract, {
        peerObservation: (ctx) => node.observePeer(ctx.input),
        brokerHealth: (ctx) => node.brokerHealth(ctx.input),
        inviteDevice: (ctx) => node.devices.invite(ctx.input),
        listDevices: (ctx) => node.devices.list(ctx.input),
        revokeDevice: (ctx) => node.devices.revoke(ctx.input),
        call: async (ctx) => toLocalResult(await node.call(ctx.input, ctx.signal)),
        status: async () => {
          const publicationAudit = publication.audit.status();
          const serviceAudit = serviceAuditState.audit.status();
          reportServiceAuditHealth(
            serviceAudit.dropped === 0 && serviceAudit.writeFailures === 0,
          );
          reportAuditHealth(
            publicationAudit.dropped === 0 && publicationAudit.writeFailures === 0,
          );
          return {
            ...(await node.status()),
            application: projection(),
            publicationAudit,
            serviceAudit,
          };
        },
      });
      return {
        value: {
          node,
          service,
          trace: publication.trace,
          serviceTrace: serviceAuditState.trace,
        },
      };
    },
    // Reverse dependency order starts HTTP shutdown first. End long-lived answers
    // in this phase, before the server's drain waits for them.
    stopAdmission: async (context) => {
      await context.use(lanesResource).drainLocal();
    },
  });

  const doorServer = managedServerResource({
    id: 'door-server',
    dependsOn: [doorResource],
    server: (context) => {
      const { node, service, trace, serviceTrace } = context.use(doorResource);
      ensureStateDir(config.agentSocket);
      return createServer({
        services: [
          service,
          createStreamDoorService(node),
          createEventDoorService(node, trace),
        ],
        rawRoutes: [createLocalServiceRoute(node, serviceTrace)],
        unix: { path: config.agentSocket, mode: 0o600 },
      });
    },
  });

  // One-release Linux machine compatibility door for pre-0.68 `@stitchwire/client` callers.
  // Keeps config, data and audit journals strictly in the machine layout (zero dual-read).
  const legacyDoorSocket = legacyAgentDoorPath(config.agentSocket, {
    explicit: options?.legacyAgentSocket,
  });
  const legacyDoorServer =
    legacyDoorSocket === undefined
      ? undefined
      : managedServerResource({
          id: 'legacy-door-server',
          dependsOn: [doorResource],
          server: (context) => {
            const { node, service, trace, serviceTrace } = context.use(doorResource);
            ensureStateDir(legacyDoorSocket);
            return createServer({
              services: [
                service,
                createStreamDoorService(node),
                createEventDoorService(node, trace),
              ],
              rawRoutes: [createLocalServiceRoute(node, serviceTrace)],
              unix: { path: legacyDoorSocket, mode: 0o600 },
            });
          },
        });

  const application = createApplication({
    id: 'stitchwire-agent',
    shutdown: { gracePeriodMs: 10_000, forceTimeoutMs: 2_000 },
    resources: [
      publicationAuditResource,
      serviceAuditResource,
      lanesResource,
      doorResource,
      doorServer,
      ...(legacyDoorServer === undefined ? [] : [legacyDoorServer]),
    ],
    onResourceFailure: (failure) => {
      wireLogger.error('[wire] resource failed', {
        resource: failure.resourceId,
        phase: failure.phase,
        error: failure.error,
      });
    },
  });

  await application.start();
  startupComplete = true;
  reportLaneHealth?.(laneHealth);
  if (agent === undefined)
    throw new Error('stitchwire agent: lanes did not publish a handle');
  const startedAgent = agent;

  return {
    ...startedAgent,
    socketPath: config.agentSocket,
    get connected() {
      return startedAgent.connected;
    },
    stop: async (shutdownOptions?: ApplicationShutdownOptions) => {
      await application.shutdown(shutdownOptions);
      if (legacyDoorSocket !== undefined) {
        try {
          rmdirSync(dirname(legacyDoorSocket));
        } catch {
          // Non-empty or already removed: leave untouched.
        }
      }
    },
  };
}
