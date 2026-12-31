import { rmdirSync } from 'node:fs';
import { userInfo } from 'node:os';
import { dirname, join } from 'node:path';
import {
  type ApplicationShutdownOptions,
  createApplication,
  defineManagedResource,
  managedServerResource,
  projectApplicationStatus,
} from 'stitchkit/application';
import { keepServiceLogShort } from 'stitchkit/local-service';
import { serveNode } from 'stitchkit/node';
import { programFolders } from 'stitchkit/program';
import { implement } from 'stitchkit/server';
import {
  localContract,
  toLocalResult,
} from '../../../contracts/src/door/local-contract.ts';
import { applicationStatus } from '../application-status.ts';
import { type Audit, createAudit } from '../broker/audit.ts';
import { AuditRecordSchema } from '../broker/audit-schema.ts';
import { ensureStateDir } from '../config/io.ts';
import type { NodeConfig } from '../config/node.ts';
import type { SelfReload } from '../fleet/reconcile.ts';
import { wireLogger } from '../logger.ts';
import { createLocalServiceRoute } from '../service/local.ts';
import { serviceTrace } from '../service/trace.ts';
import type { Agent, AgentHandle, ConfigOrigin, LaneHealth } from './agent-contract.ts';
import type { DetachedCommandDrainer } from './detached-commands.ts';
import { createEventDoorService } from './event-local.ts';
import { createAgent } from './multi-home-agent.ts';
import { publicationTrace } from './publication-trace.ts';
import { PublicationTraceJournalEventSchema } from './publication-trace-schema.ts';
import { createSshDoorUpgradeHandler } from './ssh-door.ts';
import { createStateDoorService } from './state-stream.ts';
import { createStreamDoorService } from './stream-local.ts';
export interface StartAgentOptions {
  /**
   * Explicit legacy compatibility door path for tests. On Linux machine installations (`euid === 0`
   * serving `/var/lib/stitchwire/state/agent.sock`), this defaults to `<home>/.local/state/stitchwire/agent.sock`
   * for one release so pre-0.68 `@stitchwire/client` binaries keep reaching the agent without
   * `STITCHWIRE_AGENT_SOCKET` or `/etc/environment`.
   */
  readonly legacyAgentSocket?: string | null;
  /** Optional `agent.log` trim overrides (defaults: 8 MiB ceiling, 2 MiB retained tail). */
  readonly agentLog?: {
    readonly path?: string;
    readonly maxBytes?: number;
    readonly keepBytes?: number;
    readonly checkEveryMs?: number;
  };
  /** Process-owned drainer for live commands so full reloads do not stall on command grace. */
  readonly detachedCommands?: DetachedCommandDrainer;
}

/** Upper bound on the macOS launchd `agent.log` before trimming in-place via `keepServiceLogShort`. */
const AGENT_LOG_MAX_BYTES = 8 * 1024 * 1024;
/** Newest whole-line tail retained in `agent.log` after a trim so recent diagnostics survive. */
const AGENT_LOG_KEEP_BYTES = 2 * 1024 * 1024;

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

  const stopTimings = {
    doorStopAdmissionMs: 0,
    lanesCloseMs: 0,
    serviceAuditCloseMs: 0,
    publicationAuditCloseMs: 0,
  };
  let stopAgentLog: (() => void) | undefined;
  const agentLogResource = defineManagedResource({
    id: 'agent-log',
    start: () => {
      stopAgentLog = keepServiceLogShort({
        path: options?.agentLog?.path ?? join(dirname(config.agentSocket), 'agent.log'),
        maxBytes: options?.agentLog?.maxBytes ?? AGENT_LOG_MAX_BYTES,
        keepBytes: options?.agentLog?.keepBytes ?? AGENT_LOG_KEEP_BYTES,
        ...(options?.agentLog?.checkEveryMs === undefined
          ? {}
          : { checkEveryMs: options.agentLog.checkEveryMs }),
        onError: (error) => {
          wireLogger.error('[wire] agent log trim failed', { error });
        },
      });
      return { value: undefined };
    },
    close: () => {
      stopAgentLog?.();
      stopAgentLog = undefined;
    },
  });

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
      const started = performance.now();
      await publicationAudit?.flush();
      await publicationAudit?.close();
      stopTimings.publicationAuditCloseMs = Math.round(performance.now() - started);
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
        AuditRecordSchema,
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
      const started = performance.now();
      await serviceAudit?.flush();
      await serviceAudit?.close();
      stopTimings.serviceAuditCloseMs = Math.round(performance.now() - started);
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
        {
          ...(options?.detachedCommands === undefined
            ? {}
            : { detachedCommands: options.detachedCommands }),
          directAudit: service.audit,
        },
      );
      return { value: agent };
    },
    close: async () => {
      const started = performance.now();
      await agent?.stop();
      stopTimings.lanesCloseMs = Math.round(performance.now() - started);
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
      const started = performance.now();
      await context.use(lanesResource).drainLocal();
      stopTimings.doorStopAdmissionMs = Math.round(performance.now() - started);
    },
  });

  const doorServer = managedServerResource({
    id: 'door-server',
    dependsOn: [doorResource],
    server: async (context) => {
      const { node, service, trace, serviceTrace } = context.use(doorResource);
      ensureStateDir(config.agentSocket);
      // `serveNode({ unix })` accepts via `createUnixAcceptor` so the kernel reports the calling
      // local process (`SO_PEERCRED` / `LOCAL_PEERTOKEN`) via `unixPeerOf(req)` without trusting
      // any caller-supplied header or JSON field.
      return serveNode({
        services: [
          service,
          createStreamDoorService(node),
          createEventDoorService(node, trace),
          createStateDoorService(node),
        ],
        rawRoutes: [createLocalServiceRoute(node, serviceTrace)],
        unix: { path: config.agentSocket, mode: 0o600 },
        onUpgrade: createSshDoorUpgradeHandler(node),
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
          server: async (context) => {
            const { node, service, trace, serviceTrace } = context.use(doorResource);
            ensureStateDir(legacyDoorSocket);
            return serveNode({
              services: [
                service,
                createStreamDoorService(node),
                createEventDoorService(node, trace),
              ],
              rawRoutes: [createLocalServiceRoute(node, serviceTrace)],
              unix: { path: legacyDoorSocket, mode: 0o600 },
              onUpgrade: createSshDoorUpgradeHandler(node),
            });
          },
        });

  const application = createApplication({
    id: 'stitchwire-agent',
    shutdown: { gracePeriodMs: 10_000, forceTimeoutMs: 2_000 },
    resources: [
      agentLogResource,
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
      const started = performance.now();
      const result = await application.shutdown(shutdownOptions);
      if (legacyDoorSocket !== undefined) {
        try {
          rmdirSync(dirname(legacyDoorSocket));
        } catch {
          // Non-empty or already removed: leave untouched.
        }
      }
      wireLogger.info('[wire] agent stop complete', {
        node: config.nodeId,
        outcome: result.outcome,
        totalMs: Math.round(performance.now() - started),
        phases: stopTimings,
      });
    },
  };
}
