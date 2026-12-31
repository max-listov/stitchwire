import { createRevisionSignal, type RevisionSignal } from 'stitchkit/application';
import { MAX_NODES } from '../../../contracts/src/protocol/bounds.ts';
import type { TransportCause } from '../../../contracts/src/protocol/failure.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import type { Presence } from '../../../contracts/src/protocol/presence.ts';

/**
 * Rolling sample window for per-lane and per-target RTT estimation.
 *
 * Nine recent samples evaluated at the lower median (`floor((len - 1) / 2)`, i.e. 5th of 9) make
 * baseline RTT immune to up to 4 tail spikes in 9 calls (10% p90 spikes of +40–100 ms shift the
 * median with probability < 0.09% instead of knocking the fast lane off like EWMA does), while
 * still noticing genuine sustained degradation within 5 consecutive slow calls and immediate
 * recovery when a stale lane returns a fast probe.
 */
const RTT_WINDOW_SIZE = 9;
/**
 * Tight multiplicative tie band (3%): lanes within 3% of the fastest estimate genuinely share load
 * round-robin (e.g. <= 1.8 ms at 60 ms RTT). A cross-host broker detour (e.g. +5.5 ms / +9% via a
 * second host) stays strictly outside this band so callers take the direct fast broker.
 */
const EQUIVALENCE_ENTER_RATIO = 1.03;
/**
 * Tight additive tie floor (1.5 ms): absorbs sub-millisecond loopback / local scheduling jitter on
 * low-RTT links (< 50 ms) without lumping >= 3 ms cross-host hops into round-robin.
 */
const EQUIVALENCE_ENTER_MARGIN_MS = 1.5;
/**
 * Outer hysteresis ratio (5%): once load-sharing across tied lanes or pinned to one preferred lane,
 * keep the current mode until a lane drifts past 5% of the fastest estimate (e.g. > 3.0 ms at
 * 60 ms RTT). Prevents ping-ponging between close lanes on ±1–2 ms jitter while still switching
 * decisively on a real 5+ ms improvement or degradation.
 */
const HYSTERESIS_RATIO = 1.05;
/**
 * Outer hysteresis floor (2.5 ms): minimum separation required on low-RTT links before exiting
 * load-sharing or flipping a pinned leader, preventing single-call jitter flapping.
 */
const HYSTERESIS_MARGIN_MS = 2.5;
/** Call-count trigger for probing a slower lane so steady load discovers recovery at <= 2% probe overhead. */
const EXPLORE_EVERY_CALLS = 50;
/** Time trigger (ms) for probing a slower lane so low-rate callers still fail back automatically. */
const EXPLORE_INTERVAL_MS = 30_000;

interface RttWindow {
  /** Ring buffer of the last `<= RTT_WINDOW_SIZE` clamped RTT samples (ms). */
  readonly samples: number[];
  /** Next write slot inside `samples` once full. */
  cursor: number;
  /** Cached lower-median estimate (ms), recomputed only on sample insert. */
  median: number;
}

function recordWindowSample(
  previous: RttWindow | undefined,
  sampleMs: number,
): RttWindow {
  const clamped = Math.max(0, sampleMs);
  if (previous === undefined) {
    return { samples: [clamped], cursor: 1, median: clamped };
  }
  if (previous.samples.length < RTT_WINDOW_SIZE) {
    previous.samples.push(clamped);
    previous.cursor = previous.samples.length % RTT_WINDOW_SIZE;
  } else {
    previous.samples[previous.cursor] = clamped;
    previous.cursor = (previous.cursor + 1) % RTT_WINDOW_SIZE;
  }
  const sorted = [...previous.samples].sort((a, b) => a - b);
  previous.median = sorted[Math.floor((sorted.length - 1) / 2)] ?? clamped;
  return previous;
}

/** A roster belongs to one live connection. Ordered presence notices keep its snapshot current. */
export class LanePresence {
  private nodes = new Map<string, Presence>();
  private generation = 0;
  private readonly revisions = new Map<string, number>();
  private initialized = false;
  private awaitingSnapshot = false;
  private snapshot: Promise<void> = Promise.resolve();
  private finish: (() => void) | undefined;
  private readonly listeners = new Set<() => void>();

  constructor(private readonly onChange: () => void = () => {}) {}

  subscribe(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  private notify(): void {
    this.onChange();
    for (const listener of this.listeners) listener();
  }

  get ready(): boolean {
    return this.initialized;
  }

  get pending(): boolean {
    return this.awaitingSnapshot;
  }

  serves(target: string): boolean {
    const node = this.nodes.get(target);
    return this.initialized && node?.online === true && node.serves;
  }

  /** Immutable view of the authoritative connection-local roster. */
  list(): Presence[] {
    return [...this.nodes.values()];
  }

  disconnect(): void {
    this.generation += 1;
    this.initialized = false;
    this.awaitingSnapshot = false;
    this.nodes.clear();
    this.revisions.clear();
    if (this.finish === undefined) this.notify();
    else this.finish();
  }

  connect(
    snapshot: (accept: (nodes: Presence[]) => void) => boolean,
    timeoutMs = 5_000,
  ): void {
    this.disconnect();
    this.awaitingSnapshot = true;
    const generation = this.generation;
    this.snapshot = new Promise((resolve) => {
      const timer = setTimeout(() => this.finish?.(), timeoutMs);
      const finish = () => {
        clearTimeout(timer);
        if (this.finish === finish) this.finish = undefined;
        this.awaitingSnapshot = false;
        resolve();
        this.notify();
      };
      this.finish = finish;
      const handed = snapshot((nodes) => {
        if (generation !== this.generation) return;
        this.nodes = new Map(nodes.map((node) => [node.nodeId, node]));
        this.initialized = true;
        finish();
      });
      if (!handed) finish();
    });
  }

  update(node: Presence): void {
    // The initial snapshot is newer than notices received before its acknowledgement.
    if (this.initialized) {
      this.nodes.set(node.nodeId, node);
      this.revisions.set(node.nodeId, (this.revisions.get(node.nodeId) ?? 0) + 1);
      this.notify();
    }
  }

  epoch(target: string): string {
    return `${this.generation}:${this.revisions.get(target) ?? 0}:${this.serves(target)}`;
  }

  wait(): Promise<void> {
    return this.snapshot;
  }
}

interface RoutableLane {
  readonly id?: string;
  readonly connected: boolean;
  /** A handshake refusal cannot be repaired by waiting for this same lane to reconnect. */
  readonly terminal?: boolean;
  readonly presence: LanePresence;
}

export interface TargetLaneSelectorOptions<T extends RoutableLane> {
  /** Monotonic clock in milliseconds for exploration intervals; injectable for deterministic tests. */
  now?: () => number;
  /** Resolves a stable lane identifier when the lane object does not expose `id` directly. */
  laneId?: (lane: T) => string | undefined;
}

interface IndexedLane<T> {
  readonly lane: T;
  readonly index: number;
  readonly id: string;
}

interface MeasuredLane<T> extends IndexedLane<T> {
  readonly rtt: number;
}

type RoutingMode =
  { readonly kind: 'shared' } | { readonly kind: 'single'; readonly preferredId: string };

interface ExploreState {
  /** Calls routed to equivalent lanes while slower lanes were skipped since the last exploration probe. */
  callsSinceExplore: number;
  /** Monotonic timestamp (ms) of the last exploration probe, or of the first time a slower lane was skipped. */
  lastExploreAt: number;
  /** Round-robin cursor over slower lanes so multi-lane failback probes each slower lane in turn. */
  slowCursor: number;
  /** Eligible lane identifiers observed under this state; clearing any of them resets exploration. */
  seenLanes: Set<string>;
}

type LaneSelection<T> =
  | { state: 'selected'; lane: T }
  | { state: 'aborted' }
  | {
      state: 'unavailable';
      cause: Extract<TransportCause, 'no-connected-lane' | 'presence-pending-timeout'>;
    };

export type ConnectedLaneSelection<T> =
  | { state: 'selected'; lanes: T[] }
  | { state: 'aborted' }
  | { state: 'unavailable'; cause: 'no-connected-lane' };

/** Selection happens once, before dispatch. Neither policy nor a result can trigger a retry. */
export class TargetLaneSelector<T extends RoutableLane> {
  /** Round-robin cursor in `lanes` order shared across unmeasured and equivalence-zone selections. */
  private next = 0;
  /** Per-lane `caller <-> broker` baseline RTT window (ms) seeded from broker acknowledgements. */
  private readonly laneRtt = new Map<string, RttWindow>();
  /** Per-target, per-lane transport RTT window (ms), bounded to `MAX_NODES` targets in insertion order. */
  private readonly targetRtt = new Map<NodeId, Map<string, RttWindow>>();
  /** Per-target exploration counters for slower lanes, bounded to `MAX_NODES` targets in insertion order. */
  private readonly explore = new Map<NodeId, ExploreState>();
  /** Per-target Schmitt-trigger routing mode (shared vs pinned leader), bounded to `MAX_NODES`. */
  private readonly routingMode = new Map<NodeId, RoutingMode>();
  /** Monotonic clock used for exploration cadence (wait deadlines continue to use `performance.now`). */
  private readonly now: () => number;
  private readonly resolveLaneId?: (lane: T) => string | undefined;

  constructor(
    private readonly lanes: T[],
    private readonly availability: RevisionSignal = createRevisionSignal({
      maxWaiters: 4_096,
    }),
    options: TargetLaneSelectorOptions<T> = {},
  ) {
    this.now = options.now ?? (() => performance.now());
    this.resolveLaneId = options.laneId;
    for (const lane of lanes) lane.presence.subscribe(() => this.availability.advance());
  }

  /** Record a `caller <-> broker` baseline RTT sample (ms) for a lane. */
  recordLaneRtt(laneId: string, rttMs: number): void {
    if (!Number.isFinite(rttMs) || rttMs < 0) return;
    this.laneRtt.set(laneId, recordWindowSample(this.laneRtt.get(laneId), rttMs));
  }

  /** Record a transport-only end-to-end RTT sample (ms) for `(laneId, target)`. */
  recordTargetRtt(laneId: string, target: NodeId, rttMs: number): void {
    if (!Number.isFinite(rttMs) || rttMs < 0) return;
    let perLane = this.targetRtt.get(target);
    if (perLane === undefined) {
      while (this.targetRtt.size >= MAX_NODES) {
        const oldest = this.targetRtt.keys().next().value;
        if (oldest === undefined) break;
        this.targetRtt.delete(oldest);
      }
      perLane = new Map();
      this.targetRtt.set(target, perLane);
    }
    perLane.set(laneId, recordWindowSample(perLane.get(laneId), rttMs));
  }

  /** Remove all RTT estimates and exploration history tied to a disconnected lane. */
  clearLane(laneId: string): void {
    this.laneRtt.delete(laneId);
    for (const [target, perLane] of this.targetRtt) {
      perLane.delete(laneId);
      if (perLane.size === 0) this.targetRtt.delete(target);
    }
    for (const [target, state] of this.explore) {
      if (state.seenLanes.has(laneId)) this.explore.delete(target);
    }
    for (const [target, mode] of this.routingMode) {
      if (mode.kind === 'shared' || mode.preferredId === laneId) {
        this.routingMode.delete(target);
      }
    }
  }

  private setRoutingMode(target: NodeId, mode: RoutingMode): void {
    if (!this.routingMode.has(target) && this.routingMode.size >= MAX_NODES) {
      const oldest = this.routingMode.keys().next().value;
      if (oldest !== undefined) this.routingMode.delete(oldest);
    }
    this.routingMode.set(target, mode);
  }

  private idOf(lane: T, index: number): string {
    return this.resolveLaneId?.(lane) ?? lane.id ?? String(index);
  }

  private estimateRtt(laneId: string, target: NodeId): number | undefined {
    return (
      this.targetRtt.get(target)?.get(laneId)?.median ?? this.laneRtt.get(laneId)?.median
    );
  }

  private collectEligible(accept: (lane: T) => boolean): IndexedLane<T>[] {
    const eligible: IndexedLane<T>[] = [];
    for (let index = 0; index < this.lanes.length; index += 1) {
      const lane = this.lanes[index];
      if (lane === undefined || !lane.connected || !accept(lane)) continue;
      eligible.push({ lane, index, id: this.idOf(lane, index) });
    }
    return eligible;
  }

  private pickRoundRobin(candidates: readonly IndexedLane<T>[]): T | undefined {
    let chosen: IndexedLane<T> | undefined;
    let bestDistance = this.lanes.length;
    for (const candidate of candidates) {
      const distance =
        (candidate.index - this.next + this.lanes.length) % this.lanes.length;
      if (chosen === undefined || distance < bestDistance) {
        bestDistance = distance;
        chosen = candidate;
      }
    }
    if (chosen === undefined) return undefined;
    this.next = (chosen.index + 1) % this.lanes.length;
    return chosen.lane;
  }

  private ensureExploreState(
    target: NodeId,
    now: number,
    eligible: readonly IndexedLane<T>[],
  ): ExploreState {
    let state = this.explore.get(target);
    if (state === undefined) {
      while (this.explore.size >= MAX_NODES) {
        const oldest = this.explore.keys().next().value;
        if (oldest === undefined) break;
        this.explore.delete(oldest);
      }
      // Initialize `lastExploreAt` when a slower lane is first skipped (not at 0) so the first
      // call on an asymmetric setup does not immediately explore the slower lane.
      state = {
        callsSinceExplore: 0,
        lastExploreAt: now,
        slowCursor: 0,
        seenLanes: new Set(),
      };
      this.explore.set(target, state);
    }
    for (const entry of eligible) state.seenLanes.add(entry.id);
    return state;
  }

  private serving(target: NodeId): T | undefined {
    const eligible = this.collectEligible((lane) => lane.presence.serves(target));
    if (eligible.length === 0) return undefined;
    if (eligible.length === 1) {
      this.routingMode.delete(target);
      return this.pickRoundRobin(eligible);
    }

    const measured: MeasuredLane<T>[] = [];
    const unmeasured: IndexedLane<T>[] = [];
    for (const entry of eligible) {
      const rtt = this.estimateRtt(entry.id, target);
      if (rtt === undefined) unmeasured.push(entry);
      else measured.push({ ...entry, rtt });
    }

    // No eligible lane has an RTT estimate yet: preserve deterministic round-robin across all lanes.
    if (measured.length === 0) return this.pickRoundRobin(eligible);
    // Probe unmeasured eligible lanes first so newly connected lanes acquire an initial RTT sample.
    if (unmeasured.length > 0) return this.pickRoundRobin(unmeasured);

    let fastest = measured[0];
    if (fastest === undefined) return undefined;
    for (const entry of measured) {
      if (entry.rtt < fastest.rtt) fastest = entry;
    }
    const best = fastest.rtt;
    const enterThreshold = Math.max(
      best * EQUIVALENCE_ENTER_RATIO,
      best + EQUIVALENCE_ENTER_MARGIN_MS,
    );
    const hysteresisThreshold = Math.max(
      best * HYSTERESIS_RATIO,
      best + HYSTERESIS_MARGIN_MS,
    );

    const previousMode = this.routingMode.get(target);
    let active: MeasuredLane<T>[];
    let slower: MeasuredLane<T>[];

    if (previousMode?.kind === 'shared') {
      // Already sharing load across tied lanes: stay in shared mode using the wider exit band so
      // ±1–2 ms jitter near the tie boundary does not flap between shared and single-leader modes.
      const stillShared = measured.filter((entry) => entry.rtt <= hysteresisThreshold);
      if (stillShared.length >= 2) {
        active = stillShared;
        slower = measured.filter((entry) => entry.rtt > hysteresisThreshold);
      } else {
        this.setRoutingMode(target, { kind: 'single', preferredId: fastest.id });
        active = [fastest];
        slower = measured.filter((entry) => entry.id !== fastest.id);
      }
    } else {
      const tied = measured.filter((entry) => entry.rtt <= enterThreshold);
      if (tied.length >= 2) {
        // Multiple lanes are genuinely tied within the tight inner band: share load round-robin.
        this.setRoutingMode(target, { kind: 'shared' });
        active = tied;
        slower = measured.filter((entry) => entry.rtt > enterThreshold);
      } else {
        // Single-leader mode: hold the previously preferred lane while it stays within the outer
        // hysteresis band of `fastest` so close non-tied lanes never ping-pong on small jitter.
        const preferred =
          previousMode?.kind === 'single'
            ? measured.find((entry) => entry.id === previousMode.preferredId)
            : undefined;
        const leader =
          preferred !== undefined && preferred.rtt <= hysteresisThreshold
            ? preferred
            : fastest;
        this.setRoutingMode(target, { kind: 'single', preferredId: leader.id });
        active = [leader];
        slower = measured.filter((entry) => entry.id !== leader.id);
      }
    }

    if (slower.length === 0) {
      // Every eligible lane is inside the active set; clear stale skip state so any future
      // degradation starts a fresh exploration window.
      this.explore.delete(target);
      return this.pickRoundRobin(active);
    }

    const now = this.now();
    const state = this.ensureExploreState(target, now, eligible);
    if (
      state.callsSinceExplore >= EXPLORE_EVERY_CALLS ||
      now - state.lastExploreAt >= EXPLORE_INTERVAL_MS
    ) {
      const probed = slower[state.slowCursor % slower.length];
      state.callsSinceExplore = 0;
      state.lastExploreAt = now;
      state.slowCursor = (state.slowCursor + 1) % slower.length;
      if (probed !== undefined) return probed.lane;
    }

    state.callsSinceExplore += 1;
    return this.pickRoundRobin(active);
  }

  async select(
    target: string,
    timeoutMs = 5_000,
    signal?: AbortSignal,
  ): Promise<LaneSelection<T>> {
    const deadline = performance.now() + Math.min(timeoutMs, 5_000);
    while (true) {
      const revision = this.availability.getSnapshot().revision;
      if (signal?.aborted === true) return { state: 'aborted' };
      const serving = this.serving(target);
      if (serving !== undefined) return { state: 'selected', lane: serving };
      const connected = this.lanes.filter((lane) => lane.connected);
      if (connected.length === 0 && this.lanes.every((lane) => lane.terminal === true)) {
        return { state: 'unavailable', cause: 'no-connected-lane' };
      }
      const presencePending = connected.some((lane) => !lane.presence.ready);
      // Confirmed absence still reaches one broker: it owns policy-before-offline admission.
      if (connected.length > 0 && !presencePending) {
        const lane = this.pickRoundRobin(this.collectEligible(() => true));
        if (lane !== undefined) return { state: 'selected', lane };
      }
      if (presencePending && !connected.some((lane) => lane.presence.pending)) {
        return { state: 'unavailable', cause: 'presence-pending-timeout' };
      }
      const remaining = Math.ceil(deadline - performance.now());
      if (remaining <= 0) {
        return {
          state: 'unavailable',
          cause: presencePending ? 'presence-pending-timeout' : 'no-connected-lane',
        };
      }
      const result = await this.availability.wait(
        revision,
        signal === undefined
          ? { timeoutMs: remaining }
          : { timeoutMs: remaining, signal },
      );
      if (result.outcome === 'aborted') return { state: 'aborted' };
      if (result.outcome !== 'changed') {
        return {
          state: 'unavailable',
          cause: presencePending ? 'presence-pending-timeout' : 'no-connected-lane',
        };
      }
    }
  }

  async selectConnected(
    timeoutMs = 5_000,
    signal?: AbortSignal,
  ): Promise<ConnectedLaneSelection<T>> {
    const deadline = performance.now() + Math.min(timeoutMs, 5_000);
    while (true) {
      const revision = this.availability.getSnapshot().revision;
      if (signal?.aborted === true) return { state: 'aborted' };
      const connected = this.lanes.filter((lane) => lane.connected);
      if (connected.length > 0) return { state: 'selected', lanes: connected };
      if (this.lanes.every((lane) => lane.terminal === true)) {
        return { state: 'unavailable', cause: 'no-connected-lane' };
      }
      const remaining = Math.ceil(deadline - performance.now());
      if (remaining <= 0) return { state: 'unavailable', cause: 'no-connected-lane' };
      const result = await this.availability.wait(
        revision,
        signal === undefined
          ? { timeoutMs: remaining }
          : { timeoutMs: remaining, signal },
      );
      if (result.outcome === 'aborted') return { state: 'aborted' };
      if (result.outcome !== 'changed')
        return { state: 'unavailable', cause: 'no-connected-lane' };
    }
  }
}
