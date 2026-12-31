import { createBoundedAdmission, createRevisionSignal } from 'stitchkit/application';
import type {
  LocalBrokerHealth,
  LocalBrokerHealthRequest,
  LocalBrokerHealthUnavailableReason,
} from '../../../contracts/src/door/broker-health.ts';
import type {
  LocalCall,
  LocalStreamRequest,
} from '../../../contracts/src/door/requests.ts';
import type {
  PeerObservation,
  PeerRequest,
} from '../../../contracts/src/peer-contract.ts';
import {
  type Refused,
  transportFailure,
  unclassifiedFailure,
} from '../../../contracts/src/protocol/failure.ts';
import type { Presence } from '../../../contracts/src/protocol/presence.ts';
import { bestKnownRelease } from '../../../contracts/src/protocol/release.ts';
import { type Result, syntheticResult } from '../../../contracts/src/protocol/rpc.ts';
import {
  type CallerProcess,
  serviceFailure,
} from '../../../contracts/src/service/contracts.ts';
import type { Audit } from '../broker/audit.ts';
import { dropInDirs } from '../config/drop-in.ts';
import type { BrokerEndpoint, NodeConfig } from '../config/node.ts';
import type { DirectConnectionTiming } from '../direct/connection.ts';
import { DirectManager } from '../direct/manager.ts';
import type { SelfReload } from '../fleet/reconcile.ts';
import { wireLogger } from '../logger.ts';
import { RELEASE_VERSION } from '../release-version.ts';
import { serviceAbortOrigin } from '../service/cancellation.ts';
import { ServiceExecutor } from '../service/executor.ts';
import type { TraceService } from '../service/trace.ts';
import { ExecutionAdmission, streamExecutionAdmission } from './admission.ts';
import type {
  Agent,
  AgentStatus,
  ConfigOrigin,
  LaneAgent,
  LaneHealth,
} from './agent-contract.ts';
import { createLaneAgent } from './broker-lane.ts';
import { canUpdateNodeInPlace, requiredServiceStreamKeys } from './config-update.ts';
import type { DetachedCommandDrainer } from './detached-commands.ts';
import { NodeDevices } from './devices.ts';
import { topicAllowance } from './event-policy.ts';
import { EventSubscriptions } from './event-subscriptions.ts';
import { FleetFollower } from './fleet-follower.ts';
import type { LaneRetryPolicy } from './lane-event-iterator.ts';
import { TargetLaneSelector } from './lane-routing.ts';
import { LocalEventBus } from './local-events.ts';
import { LocalServiceStreamCoordinator } from './local-service-stream.ts';
import { MultiHomePublisher } from './multi-home-publisher.ts';
import { PeerObserver } from './peer-observation.ts';
import { mergePresence } from './presence.ts';
import type { TracePublication } from './publication-trace.ts';
import { RequestDeadline } from './request-deadline.ts';
import { RevokedDeviceStore, revokedDevicesPath } from './revoked-devices.ts';
import { RoutedStream } from './routed-stream.ts';
import { ServiceDeclarer } from './service-declarations.ts';
import type {
  SshCallerCallbacks,
  SshCallerOpenRequest,
  SshCallerOpenResult,
} from './ssh-caller.ts';
import { SshTargetManager } from './ssh-target.ts';
import { projectDoorStateSnapshot, StateStreamHub } from './state-stream.ts';
import type { StreamConsumerEvent } from './stream-consumer.ts';
import { TopicDeclarer } from './topic-declarations.ts';

/** Intervals and lifecycle hooks a caller or test supplies to `createAgent`. */
interface AgentTiming {
  /** How often owners' declaration files are re-read. */
  declarationPollMs?: number;
  /** The pause policy of an event subscription that lost its lane. */
  subscriptionRetry?: LaneRetryPolicy;
  /** Producer slow-consumer credit timeout override for local service-stream loopback tests. */
  streamSlowConsumerTimeoutMs?: number;
  /** Process-owned drainer that adopts live remote commands so reloads do not stall on command grace. */
  detachedCommands?: DetachedCommandDrainer;
  /** Node audit journal receiving direct connection lifecycle, stream and SSH admission records. */
  directAudit?: Audit;
  /** Timing overrides for direct mTLS handshake/probe watchdogs (used in deterministic tests). */
  directTiming?: DirectConnectionTiming;
}
/** Why nothing could be dispatched: no lane was connected, or presence never became authoritative. */
function noLaneFailure(cause: 'no-connected-lane' | 'presence-pending-timeout'): Refused {
  return transportFailure(
    cause,
    cause === 'presence-pending-timeout'
      ? 'broker presence did not become authoritative before dispatch deadline'
      : 'no broker lane connected before dispatch deadline',
  );
}

interface BrokerLane {
  endpoint: BrokerEndpoint;
  agent: LaneAgent;
}

/** The node's side of the wire: one lane per configured broker, merged behind a single agent handle. */
export function createAgent(
  config: NodeConfig,
  origin?: ConfigOrigin,
  onLaneHealth: (health: LaneHealth) => void = () => {},
  trace?: TracePublication,
  /** Restart this agent from its configuration file. Absent, a rewritten file waits for a restart. */
  reload?: SelfReload,
  traceService?: TraceService,
  timing: AgentTiming = {},
): Agent {
  let currentConfig = config;
  let currentOrigin = origin;
  const dropIn = dropInDirs(config, origin?.path);
  const reservedServiceKeys = requiredServiceStreamKeys(
    config,
    dropIn.services !== undefined,
  );
  let directManager: DirectManager | undefined;
  /** The fleet bundle this node keeps, and the configuration it projects. */
  const fleet = new FleetFollower(
    config.nodeId,
    config.fleet,
    config,
    origin?.path,
    reload,
    () => directManager?.pushFleetUpdateToAll(),
  );
  const revokedDevices = new RevokedDeviceStore(revokedDevicesPath(config.agentSocket));
  const serviceExecutor = new ServiceExecutor(
    config.services,
    config.nodeId,
    undefined,
    traceService,
    (device) => revokedDevices.isRevoked(device),
  );
  const sshTargets = new SshTargetManager(config);
  const executionAdmission = new ExecutionAdmission(config.admission, config.allow);
  const streamAdmission = streamExecutionAdmission(config, dropIn.services !== undefined);
  // Shared across every broker lane and local service-stream loopback so `maxStreamConsumers`
  // enforces one node-wide ceiling on active consumer iterators.
  const streamConsumerSlots = createBoundedAdmission({
    policy: { global: { maxConcurrent: config.admission.maxStreamConsumers } },
  });
  const localServiceStreams = new LocalServiceStreamCoordinator(
    config,
    serviceExecutor,
    streamConsumerSlots,
    streamAdmission,
    timing.streamSlowConsumerTimeoutMs,
  );
  const availability = createRevisionSignal({ maxWaiters: 4_096 });
  const report = (): void =>
    onLaneHealth({
      connected: lanes.filter((lane) => lane.agent.connected).length,
      total: lanes.length,
    });
  /** Topics this node's owners declare, told to every broker lane as it connects. */
  const declarer = new TopicDeclarer(
    config.nodeId,
    config.events,
    timing.declarationPollMs,
    dropIn.events,
  );
  /** Services this node's owners declare: served here, and their callers told to every broker lane. */
  let lanes: BrokerLane[] = [];
  const serviceDeclarer = new ServiceDeclarer(
    config.nodeId,
    config.services,
    (policy) => {
      serviceExecutor.replacePolicy(policy);
      localServiceStreams.revokeDisallowed(policy);
      for (const lane of lanes) lane.agent.revokeDisallowedStreams(policy);
      directManager?.updatePolicy(currentConfig, policy);
    },
    timing.declarationPollMs,
    dropIn.services,
  );
  // Holds the selector, device manager, and state hub once built below so lane callbacks registered
  // during construction never observe a TDZ while still routing passive updates and reconnects.
  let activeSelector: TargetLaneSelector<LaneAgent> | undefined;
  let nodeDevices: NodeDevices | undefined;
  let stateHub: StateStreamHub | undefined;
  lanes = config.brokers.map((endpoint) => ({
    endpoint,
    agent: createLaneAgent(
      { ...config, ...endpoint },
      executionAdmission,
      streamAdmission,
      streamConsumerSlots,
      origin,
      () => {
        report();
        availability.advance();
        declarer.laneChanged(endpoint.id);
        serviceDeclarer.laneChanged(endpoint.id);
        fleet.laneChanged(endpoint.id);
        nodeDevices?.laneChanged(endpoint.id);
        stateHub?.notify();
        void directManager?.refreshNetwork();
      },
      serviceExecutor,
      trace,
      traceService,
      {
        onLaneRtt: (rttMs) => activeSelector?.recordLaneRtt(endpoint.id, rttMs),
        onTargetRtt: (target, rttMs) =>
          activeSelector?.recordTargetRtt(endpoint.id, target, rttMs),
        onDisconnect: () => activeSelector?.clearLane(endpoint.id),
      },
      sshTargets,
      timing.detachedCommands,
    ),
  }));
  stateHub = new StateStreamHub(() =>
    projectDoorStateSnapshot({
      config: currentConfig,
      lanes: lanes.map((lane) => lane.agent.laneState()),
      topicDeclarations: declarer.snapshot(),
      serviceDeclarations: serviceDeclarer.snapshot(),
      bundle: fleet.snapshot(),
      devices: revokedDevices.status(),
    }),
  );
  const notifyState = () => stateHub?.notify();
  declarer.onStateChange(notifyState);
  serviceDeclarer.onStateChange(notifyState);
  fleet.onStateChange(notifyState);
  revokedDevices.onChange(notifyState);
  for (const lane of lanes) {
    declarer.attach(lane.endpoint.id, lane.agent);
    serviceDeclarer.attach(lane.endpoint.id, lane.agent);
    fleet.attach(lane.endpoint.id, lane.agent);
    lane.agent.presence.subscribe(notifyState);
    lane.agent.onFleetOffer((serial) => fleet.offered(lane.endpoint.id, serial));
    lane.agent.onServiceDeclareAck((ack) =>
      serviceDeclarer.applyLaneAck(lane.endpoint.id, ack),
    );
    lane.agent.onTopicDeclareAck((ack) => declarer.applyLaneAck(lane.endpoint.id, ack));
  }
  if (config.direct.enabled) {
    directManager = new DirectManager({
      getConfig: () => currentConfig,
      serviceExecutor,
      streamAdmission,
      streamConsumerSlots,
      sshTargets,
      fleet,
      audit: timing.directAudit,
      traceService,
      onAvailabilityChange: () => availability.advance(),
      onEndpointsChanged: (endpoints) => {
        for (const lane of lanes) lane.agent.announceDirectEndpoints(endpoints);
      },
      timing: timing.directTiming,
    });
    for (const lane of lanes) {
      lane.agent.onDirectPeerHints((hints) =>
        directManager?.ingestPeerHints(hints.peers),
      );
    }
    void directManager.start().catch((error: unknown) => {
      wireLogger.error('[wire:direct] failed to start direct LAN listener', {
        node: config.nodeId,
        error,
      });
    });
  }
  declarer.start();
  serviceDeclarer.start();
  fleet.start();
  // Stated once at construction: a lane that never manages to connect never fires a connection
  // change either, so without this a node that reached nothing would have nothing to report.
  report();
  nodeDevices = new NodeDevices(config.nodeId, lanes, revokedDevices, (device) => {
    for (const lane of lanes) lane.agent.revokeDeviceStreams(device);
  });
  for (const lane of lanes) nodeDevices.laneChanged(lane.endpoint.id);
  const devicesManager = nodeDevices;
  const laneIds = new Map<LaneAgent, string>(
    lanes.map((lane) => [lane.agent, lane.endpoint.id]),
  );
  const selector = new TargetLaneSelector(
    lanes.map((lane) => lane.agent),
    availability,
    { laneId: (agent) => laneIds.get(agent) },
  );
  activeSelector = selector;
  const peerObserver = new PeerObserver(config.nodeId);
  const observePeer = async (request: PeerRequest): Promise<PeerObservation> => {
    const candidates = lanes.filter(
      (lane) => request.route === undefined || lane.endpoint.id === request.route,
    );
    if (candidates.length === 0)
      return peerObserver.unavailable(request.to, 'unsupported');
    // Stable declared order keeps cache hits on one route. Explicit route never retries elsewhere.
    const lane =
      candidates.find(
        (lane) => lane.agent.connected && lane.agent.presence.serves(request.to),
      ) ?? candidates.find((lane) => lane.agent.connected);
    if (!lane) return peerObserver.unavailable(request.to, 'offline');
    let probed = false;
    const observation = await peerObserver.read(request, {
      id: lane.endpoint.id,
      url: lane.endpoint.url,
      epoch: (target) => lane.agent.presence.epoch(target),
      probe: (target) => {
        probed = true;
        return lane.agent.probePeer(target);
      },
    });
    // Passively feed fresh successful peer probes into the selector without double-counting
    // cached reads or single-flight coalesced readers, and skip if the lane disconnected
    // while awaiting the probe so stale RTT is never re-inserted after `clearLane()`.
    if (
      probed &&
      lane.agent.connected &&
      observation.outcome === 'ok' &&
      observation.route !== null &&
      observation.latestMs !== null
    ) {
      selector.recordTargetRtt(observation.route.id, request.to, observation.latestMs);
    }
    return observation;
  };
  /** One broker's whole health snapshot, asked over this node's own lane to it. */
  const brokerHealth = async ({
    lane: id,
  }: LocalBrokerHealthRequest): Promise<LocalBrokerHealth> => {
    const lane = lanes.find((candidate) => candidate.endpoint.id === id);
    const unavailable = (
      reason: LocalBrokerHealthUnavailableReason,
      detail: string | null,
    ) => ({ status: 'unavailable', lane: id, reason, detail }) as const;
    if (lane === undefined) return unavailable('unknown-lane', null);
    if (!lane.agent.connected) return unavailable('offline', null);
    const answer = await lane.agent.readBrokerHealth();
    if (answer === null)
      return unavailable('failed', 'the broker did not answer within the lane deadline');
    return answer.status === 'read'
      ? { status: 'read', lane: id, health: answer.health }
      : unavailable('refused', answer.detail);
  };
  /** Delivery that never leaves the machine, sitting beside the broker lanes rather than instead of
   *  them. See `local-events.ts` for why it is a source and not a second path. */
  const localBus = new LocalEventBus();
  const subscriptions = new EventSubscriptions(
    config,
    lanes,
    localBus,
    timing.subscriptionRetry,
  );
  const publisher = new MultiHomePublisher(
    config.nodeId,
    selector,
    localBus,
    config.admission,
    topicAllowance(config.events, 'publish'),
  );

  const call = async (request: LocalCall, signal?: AbortSignal): Promise<Result> => {
    const budgetMs = request.timeoutMs ?? currentConfig.defaultTimeoutMs;
    const deadline = new RequestDeadline(budgetMs);
    const selected = await selector.select(request.to, budgetMs, signal);
    if (selected.state === 'aborted' || signal?.aborted === true)
      return syntheticResult(
        crypto.randomUUID(),
        unclassifiedFailure('cancelled', 'the caller withdrew before dispatch'),
      );
    if (selected.state === 'selected') {
      const timeoutMs = deadline.remaining();
      if (timeoutMs <= 0)
        return syntheticResult(
          crypto.randomUUID(),
          unclassifiedFailure('timeout', 'the request deadline elapsed before dispatch'),
        );
      return selected.lane.call({ ...request, timeoutMs }, signal);
    }
    return syntheticResult(crypto.randomUUID(), noLaneFailure(selected.cause));
  };

  async function* failedStream(
    refused: Refused,
    reason: 'cancelled' | 'timeout' | 'disconnect',
  ): AsyncIterableIterator<StreamConsumerEvent> {
    yield {
      streamId: crypto.randomUUID(),
      from: 'broker',
      reason,
      delivery: 'not-dispatched',
      ...refused,
    };
  }
  /**
   * Attempts to acquire an alive direct mTLS lane to `target`. When idle longer than 2 s, runs a
   * bounded pre-dispatch `direct:ping` (250 ms ceiling) so silently dropped links fall through to
   * the broker with zero double execution.
   */
  const tryDirectLane = async (
    target: string,
    remainingMs: number,
  ): Promise<ReturnType<DirectManager['readyLaneFor']>> => {
    const candidate = directManager?.readyLaneFor(target);
    if (candidate === undefined) return undefined;
    const alive = await candidate.ensureAlive(Math.min(250, Math.max(50, remainingMs)));
    return alive ? candidate : undefined;
  };

  const openStream = (
    request: LocalStreamRequest,
    callerProcess?: CallerProcess,
  ): AsyncIterableIterator<StreamConsumerEvent> => {
    /**
     * A service stream addressed to THIS serving node runs locally through `ServiceExecutor` and
     * `StreamConsumer` instead of crossing a broker lane — the same reasoning as unary self-call
     * below. `serves: false` and profile streams stay on the broker path deliberately.
     */
    const isServiceStream = 'source' in request && request.source.kind === 'service';
    if (request.to === config.nodeId && config.serves && isServiceStream) {
      return localServiceStreams.open(request, callerProcess);
    }
    const budgetMs = request.timeoutMs ?? currentConfig.defaultTimeoutMs;
    const deadline = new RequestDeadline(budgetMs);
    const controller = new AbortController();
    const routeSelection = (async () => {
      if (isServiceStream && directManager !== undefined) {
        const directLane = await tryDirectLane(request.to, deadline.remaining());
        if (directLane !== undefined) {
          return { state: 'direct' as const, lane: directLane };
        }
      }
      return selector.select(request.to, deadline.remaining(), controller.signal);
    })();
    return new RoutedStream(
      routeSelection,
      (selected) => {
        if (selected.state === 'direct') {
          const timeoutMs = deadline.remaining();
          if (timeoutMs <= 0)
            return failedStream(
              unclassifiedFailure(
                'timeout',
                'the stream deadline elapsed before dispatch',
              ),
              'timeout',
            );
          return selected.lane.openStream({ ...request, timeoutMs }, callerProcess);
        }
        if (selected.state === 'aborted')
          return failedStream(
            unclassifiedFailure(
              'cancelled',
              'the caller withdrew before stream dispatch',
            ),
            'cancelled',
          );
        if (selected.state === 'unavailable')
          return failedStream(noLaneFailure(selected.cause), 'disconnect');
        const timeoutMs = deadline.remaining();
        if (timeoutMs <= 0)
          return failedStream(
            unclassifiedFailure('timeout', 'the stream deadline elapsed before dispatch'),
            'timeout',
          );
        return selected.lane.openStream({ ...request, timeoutMs }, callerProcess);
      },
      () => controller.abort(),
    );
  };

  const status = async (): Promise<AgentStatus> => {
    const statuses = await Promise.all(lanes.map((lane) => lane.agent.status()));
    const first = statuses[0];
    if (first === undefined) throw new Error('parsed node config has no broker lanes');
    const nodes = new Map<string, Presence>();
    for (const laneStatus of statuses) {
      for (const presence of laneStatus.nodes) {
        const current = nodes.get(presence.nodeId);
        if (current === undefined) {
          nodes.set(presence.nodeId, { ...presence, country: presence.country ?? null });
          continue;
        }
        nodes.set(presence.nodeId, mergePresence(current, presence));
      }
    }
    /**
     * One release standing out of several lanes, and `checkedAt`/`ok` must describe the SAME
     * attempt.
     *
     * Taking the newest timestamp from one lane and the optimistic `ok` from another produced a
     * steady-state lie on a multi-homed node: lane A connected once and went quiet, lane B keeps
     * failing every few seconds, and the pair read as "confirmed, seconds ago" — a failure's
     * freshness attached to a success. So the most recent attempt wins whole, and `latest` is the
     * best any lane actually confirmed, which is a different question and legitimately separate.
     */
    const checks = statuses
      .map((laneStatus) => laneStatus.release)
      .filter((r) => r !== undefined);
    const attempted = checks.filter((check) => check.checkedAt !== null);
    const newest = attempted
      .sort((left, right) => ((left.checkedAt ?? '') < (right.checkedAt ?? '') ? -1 : 1))
      .at(-1);
    const release = {
      current: RELEASE_VERSION,
      latest: bestKnownRelease(checks.map((check) => check.latest)),
      latestAt: null,
      checkedAt: newest?.checkedAt ?? null,
      // No attempt has settled yet: nothing has succeeded, and saying otherwise is the reassuring
      // reading this whole record exists to refuse. `checkedAt: null` beside it is what says the
      // difference between "asked and failed" and "not asked yet".
      ok: newest?.ok ?? false,
    };
    return {
      ...first,
      connected: statuses.some((laneStatus) => laneStatus.connected),
      release,
      lanes: statuses.flatMap((laneStatus) => laneStatus.lanes),
      events: {
        ...first.events,
        ...subscriptions.snapshot(),
        declarations: declarer.snapshot(),
        pendingPublishes:
          publisher.pending +
          statuses.reduce(
            (total, laneStatus) => total + laneStatus.events.pendingPublishes,
            0,
          ),
        localDelivery: localBus.diagnostics(),
      },
      services: (() => {
        const ingressRefusals = serviceExecutor.ingressRefusals();
        return {
          ...first.services,
          declarations: serviceDeclarer.snapshot(),
          ...(ingressRefusals.length === 0 ? {} : { ingressRefusals }),
        };
      })(),
      bundle: fleet.snapshot(),
      nodes: [...nodes.values()].sort((left, right) =>
        left.nodeId.localeCompare(right.nodeId),
      ),
      ...(directManager === undefined ? {} : { direct: directManager.status() }),
      ...(revokedDevices.status() === undefined
        ? {}
        : { devices: revokedDevices.status() }),
    };
  };

  const openSsh = async (
    request: SshCallerOpenRequest,
    callbacks: SshCallerCallbacks,
  ): Promise<SshCallerOpenResult> => {
    const timeoutMs = Math.max(1_000, request.timeoutMs ?? 20_000);
    const deadline = new RequestDeadline(timeoutMs);
    if (directManager !== undefined) {
      const directLane = await tryDirectLane(request.to, deadline.remaining());
      if (directLane !== undefined) {
        const remaining = deadline.remaining();
        if (remaining <= 0) {
          return {
            ok: false,
            refused: transportFailure(
              'acknowledgement-timeout',
              `ssh open timed out after ${timeoutMs}ms`,
            ),
          };
        }
        return directLane.openSsh({ ...request, timeoutMs: remaining }, callbacks);
      }
    }
    const selected = await selector.select(request.to, deadline.remaining());
    if (selected.state === 'aborted') {
      return {
        ok: false,
        refused: unclassifiedFailure('cancelled', 'ssh open cancelled'),
      };
    }
    if (selected.state === 'unavailable') {
      return { ok: false, refused: noLaneFailure(selected.cause) };
    }
    const remaining = deadline.remaining();
    if (remaining <= 0) {
      return {
        ok: false,
        refused: transportFailure(
          'acknowledgement-timeout',
          `ssh open timed out after ${timeoutMs}ms`,
        ),
      };
    }
    return selected.lane.openSsh({ ...request, timeoutMs: remaining }, callbacks);
  };

  const multiHome: Agent = {
    invokeService: async (request, signal, callerProcess, invocationId) => {
      if (signal?.aborted)
        return serviceFailure(
          'cancelled',
          'not-dispatched',
          null,
          'none',
          undefined,
          serviceAbortOrigin(signal),
        );
      /**
       * A call this node addresses to ITSELF has no reason to cross the wire. The executor that
       * would run it lives here, and so does the grant table that authorises it: `resolveService`
       * reads the same caller/target/operation grant the broker would have read, and additionally
       * checks the binding, the descriptor revision and the limits — which the broker cannot,
       * because it never receives descriptors. So the broker's copy adds no independent authority
       * on this path; it adds distance.
       *
       * And distance is the whole cost. Measured 2026-09-10 on a deployment whose brokers answer
       * in 211 ms: one unary operation addressed to SELF took 422–431 ms through the broker, while
       * the same operation addressed to a REMOTE node — one whose broker runs on its own machine —
       * took 216–229 ms. Calling yourself costs twice as much as calling another continent, because
       * the request travels node → broker → node and the response travels back the same way.
       *
       * `serves: false` takes the broker path deliberately: such a node is not selectable as a target
       * at the broker (`registry.ts`), and a shortcut here would silently start serving what the
       * fleet was told this node does not serve.
       */
      if (request.to === config.nodeId && config.serves)
        return serviceExecutor.execute(
          {
            ...request,
            id: crypto.randomUUID(),
            from: config.nodeId,
            ...(callerProcess === undefined ? {} : { callerProcess }),
          },
          signal ?? new AbortController().signal,
        );
      const deadline = new RequestDeadline(request.timeoutMs);
      if (directManager !== undefined) {
        const directLane = await tryDirectLane(request.to, deadline.remaining());
        if (signal?.aborted)
          return serviceFailure(
            'cancelled',
            'not-dispatched',
            null,
            'none',
            undefined,
            serviceAbortOrigin(signal),
          );
        if (directLane !== undefined) {
          const remaining = deadline.remaining();
          if (remaining <= 0)
            return serviceFailure(
              'timeout',
              'not-dispatched',
              null,
              'none',
              undefined,
              'caller-deadline',
            );
          return directLane.invokeService(
            { ...request, timeoutMs: remaining },
            signal,
            callerProcess,
            invocationId,
          );
        }
      }
      const selected = await selector.select(request.to, deadline.remaining(), signal);
      const timeoutMs = deadline.remaining();
      if (selected.state === 'aborted' || signal?.aborted)
        return serviceFailure(
          'cancelled',
          'not-dispatched',
          null,
          'none',
          undefined,
          serviceAbortOrigin(signal),
        );
      if (selected.state === 'unavailable')
        return serviceFailure('unavailable', 'not-dispatched', selected.cause);
      if (timeoutMs <= 0)
        return serviceFailure(
          'timeout',
          'not-dispatched',
          null,
          'none',
          undefined,
          'caller-deadline',
        );
      return selected.lane.invokeService(
        { ...request, timeoutMs },
        signal,
        callerProcess,
        invocationId,
      );
    },
    observePeer,
    brokerHealth,
    devices: devicesManager,
    call,
    openStream,
    openSsh,
    publishEvent: (request, signal) => publisher.publish(request, signal),
    subscribeEvents: (request) => subscriptions.open(request),
    followState: () => stateHub.subscribe(),
    status,
    get connected() {
      return lanes.some((lane) => lane.agent.connected);
    },
    drainLocal: async () => {
      stateHub.close();
      executionAdmission.stopAdmission();
      streamAdmission.stopAdmission();
      streamConsumerSlots.stopAdmission();
      publisher.stopAdmission();
      declarer.stop();
      serviceDeclarer.stop();
      fleet.stop();
      sshTargets.stop();
      availability.close();
      // Cancel every lane's producers and active loopback streams synchronously BEFORE
      // `serviceExecutor.drain()` aborts owner HTTP bodies so quiet open service streams never
      // enter the error-reporting path into a closing lane.
      const localStreamDrain = localServiceStreams.drain();
      const directProducerStop = directManager?.stopProducers() ?? Promise.resolve();
      const producerStops = lanes.map((lane) => lane.agent.stopProducers());
      const laneDrains = lanes.map((lane) => lane.agent.drainLocal());
      const serviceDrain = serviceExecutor.drain();
      await Promise.all([
        localStreamDrain,
        directProducerStop,
        ...producerStops,
        serviceDrain,
        ...laneDrains,
        subscriptions.drain(),
      ]);
    },
    update: async (nextConfig, nextOrigin) => {
      // Phase 1: resolve drop-in directories and read/plan all declarations without mutating state.
      const effectiveOrigin = nextOrigin ?? currentOrigin;
      const nextDropIn = dropInDirs(nextConfig, effectiveOrigin?.path);
      if (
        !canUpdateNodeInPlace(
          currentConfig,
          nextConfig,
          reservedServiceKeys,
          nextDropIn.services !== undefined,
        )
      ) {
        return 'restart';
      }
      let servicePlan: ReturnType<typeof serviceDeclarer.prepareConfigUpdate>;
      let topicPlan: ReturnType<typeof declarer.prepareConfigUpdate>;
      let nextPublishAllowance: ReturnType<typeof topicAllowance>;
      let nextSubscribeAllowance: ReturnType<typeof topicAllowance>;
      try {
        servicePlan = serviceDeclarer.prepareConfigUpdate(
          nextConfig.services,
          nextDropIn.services,
        );
        topicPlan = declarer.prepareConfigUpdate(nextConfig.events, nextDropIn.events);
        nextPublishAllowance = topicAllowance(nextConfig.events, 'publish');
        nextSubscribeAllowance = topicAllowance(nextConfig.events, 'subscribe');
      } catch (error) {
        wireLogger.error(
          '[wire] agent in-place prepare failed; falling back to restart',
          {
            node: currentConfig.nodeId,
            error,
          },
        );
        return 'restart';
      }
      // Phase 2: commit all live policy tables synchronously with no awaits in between.
      // Any unexpected error mid-commit signals full replacement so half-applied policy never runs.
      try {
        currentConfig = nextConfig;
        currentOrigin = effectiveOrigin;
        localServiceStreams.updateDefaultTimeoutMs(nextConfig.defaultTimeoutMs);
        // Updates `ServiceExecutor` first and revokes disallowed service streams immediately.
        serviceDeclarer.commitConfigUpdate(servicePlan);
        declarer.commitConfigUpdate(topicPlan);
        publisher.updateAllowance(nextPublishAllowance);
        subscriptions.updateAllowance(nextSubscribeAllowance);
        for (const lane of lanes) lane.agent.updateConfig(nextConfig, effectiveOrigin);
        // Replaces SSH target policy first, then revokes disallowed pending/active SSH sessions.
        sshTargets.updateConfig(nextConfig.ssh);
        directManager?.updatePolicy(nextConfig, serviceExecutor.currentPolicy());
        fleet.updateRunning(nextConfig);
        // Phase 3: revoke active event subscriptions disallowed by the newly committed tables.
        subscriptions.revokeDisallowed();
        for (const lane of lanes) lane.agent.revokeDisallowedSubscriptions();
        stateHub.notify();
      } catch (error) {
        wireLogger.error(
          '[wire] agent in-place commit failed; restarting with fresh handle',
          {
            node: currentConfig.nodeId,
            error,
          },
        );
        throw error;
      }
      await Promise.all([
        servicePlan.changed ? serviceDeclarer.announceCurrent() : Promise.resolve(),
        topicPlan.changed ? declarer.announceCurrent() : Promise.resolve(),
      ]);
      return 'applied';
    },
    stop: async () => {
      const stopStarted = performance.now();
      const drainLocalStarted = performance.now();
      await multiHome.drainLocal();
      const drainLocalMs = Math.round(performance.now() - drainLocalStarted);

      const lanesStopStarted = performance.now();
      await Promise.all([
        ...lanes.map((lane) => lane.agent.stop()),
        directManager?.stop() ?? Promise.resolve(),
      ]);
      const lanesStopMs = Math.round(performance.now() - lanesStopStarted);

      const admissionsStarted = performance.now();
      const activeBeforeDrain = {
        execution: executionAdmission.active,
        streamProducer: streamAdmission.active,
        streamConsumer: streamConsumerSlots.getSnapshot().active,
        publish: publisher.pending,
      };
      const timed = async (work: Promise<unknown>): Promise<number> => {
        const started = performance.now();
        await work;
        return Math.round(performance.now() - started);
      };
      const [executionMs, streamProducerMs, streamConsumerMs, publishMs] =
        await Promise.all([
          timing.detachedCommands === undefined
            ? timed(executionAdmission.drain())
            : Promise.resolve(0),
          timed(streamAdmission.drain()),
          timed(streamConsumerSlots.drain()),
          timed(publisher.drain()),
        ]);
      const admissionsDrainMs = Math.round(performance.now() - admissionsStarted);
      wireLogger.info('[wire] agent lanes stopped', {
        node: config.nodeId,
        totalMs: Math.round(performance.now() - stopStarted),
        drainLocalMs,
        lanesStopMs,
        admissionsDrainMs,
        activeBeforeDrain,
        waitMs: {
          execution: executionMs,
          streamProducer: streamProducerMs,
          streamConsumer: streamConsumerMs,
          publish: publishMs,
        },
        detachedCommands: timing.detachedCommands?.pending ?? 0,
      });
    },
  };
  return multiHome;
}
