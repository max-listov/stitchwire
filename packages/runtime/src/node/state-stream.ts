import { existsSync } from 'node:fs';
import { implement } from 'stitchkit/server';
import { LOCAL_API_VERSION } from '../../../contracts/src/door/common.ts';
import type {
  LocalStateFrame,
  LocalStateLane,
  LocalStateNode,
  LocalStateSnapshot,
} from '../../../contracts/src/door/state.ts';
import type {
  DeviceRevocationStatus,
  ServiceDeclarationsStatus,
  TopicDeclarationsStatus,
} from '../../../contracts/src/door/status.ts';
import { stateDoorContract } from '../../../contracts/src/door/streams.ts';
import type { FleetNodeStatus } from '../../../contracts/src/fleet/status.ts';
import type { Presence } from '../../../contracts/src/protocol/presence.ts';
import type { NodeConfig } from '../config/node.ts';
import { RELEASE_VERSION } from '../release-version.ts';
import { endOnDeparture } from './departure.ts';
import { mergePresence } from './presence.ts';

/**
 * Single-slot coalescing queue for one state-stream subscriber.
 *
 * Holds at most ONE unread snapshot (the latest one) regardless of how many state changes occur
 * while a slow reader is paused. Memory per subscriber is strictly O(1).
 */
class LatestStateSlot {
  private pending:
    | { has: true; frame: LocalStateFrame; json: string | null }
    | { has: false } = {
    has: false,
  };
  private lastDeliveredJson: string | null = null;
  private closed = false;
  private waiter: (() => void) | null = null;

  pushState(state: LocalStateSnapshot, key: string): void {
    if (this.closed) return;
    if (key === this.lastDeliveredJson) {
      // Returned to the exact state already delivered to this reader: drop any stale pending frame.
      this.pending = { has: false };
      return;
    }
    if (this.pending.has && this.pending.json === key) {
      // This reader already has this exact state queued; avoid waking or duplicating work.
      return;
    }
    this.pending = {
      has: true,
      frame: { v: LOCAL_API_VERSION, kind: 'state', state },
      json: key,
    };
    const wake = this.waiter;
    this.waiter = null;
    wake?.();
  }

  end(frame: LocalStateFrame): void {
    if (this.closed) return;
    this.closed = true;
    this.pending = { has: true, frame, json: null };
    const wake = this.waiter;
    this.waiter = null;
    wake?.();
  }

  abort(): void {
    if (this.closed) return;
    this.closed = true;
    this.pending = { has: false };
    const wake = this.waiter;
    this.waiter = null;
    wake?.();
  }

  async next(): Promise<IteratorResult<LocalStateFrame>> {
    while (!this.pending.has && !this.closed) {
      await new Promise<void>((resolve) => {
        this.waiter = resolve;
      });
    }
    if (this.pending.has) {
      const { frame, json } = this.pending;
      this.pending = { has: false };
      if (json !== null) this.lastDeliveredJson = json;
      return { done: false, value: frame };
    }
    return { done: true, value: undefined };
  }
}

/**
 * Canonical change-detection key for a state snapshot.
 *
 * Strips `lanes[].lastFailure.at` so repeated identical redial errors while a broker is down do
 * not spam frames; any change to `connected`, `lastFailure.reason`, `lastFailure.refused`, or any
 * other state field immediately produces a new key and emits the full snapshot with its fresh `at`.
 */
function stateChangeKey(snapshot: LocalStateSnapshot): string {
  return JSON.stringify({
    ...snapshot,
    lanes: snapshot.lanes.map((lane) => ({
      ...lane,
      lastFailure:
        lane.lastFailure === null
          ? null
          : { reason: lane.lastFailure.reason, refused: lane.lastFailure.refused },
    })),
  });
}

/**
 * Event-driven hub publishing complete `LocalStateSnapshot` frames to local `/wire/state` readers.
 *
 * - Zero timers: snapshots are computed only when an agent event calls `notify()`, and only while
 *   at least one subscriber is attached.
 * - Microtask-coalesced and JSON-deduplicated: bursts of synchronous updates emit one frame, and
 *   events that do not change any state field emit nothing.
 * - Each subscriber owns a `LatestStateSlot`, so a slow reader drops intermediate frames and holds
 *   at most one frame in memory.
 */
export class StateStreamHub {
  private readonly subscribers = new Set<LatestStateSlot>();
  private scheduled = false;
  private closed = false;

  constructor(private readonly readSnapshot: () => LocalStateSnapshot) {}

  /** Number of currently attached `/wire/state` subscribers. */
  get subscriberCount(): number {
    return this.subscribers.size;
  }

  /** Schedules a microtask check; zero work when no subscriber is attached. */
  notify(): void {
    if (this.closed || this.subscribers.size === 0 || this.scheduled) return;
    this.scheduled = true;
    queueMicrotask(() => {
      this.scheduled = false;
      if (this.closed || this.subscribers.size === 0) return;
      const snapshot = this.readSnapshot();
      const key = stateChangeKey(snapshot);
      // Compare per subscriber (never against a shared hub-wide key) so a concurrent `subscribe()`
      // between a state mutation and this microtask cannot hide the change from earlier readers.
      for (const subscriber of this.subscribers) {
        subscriber.pushState(snapshot, key);
      }
    });
  }

  /** Opens a pull-based iterator yielding the initial snapshot immediately, then only changes. */
  subscribe(): AsyncIterableIterator<LocalStateFrame> {
    const slot = new LatestStateSlot();
    if (this.closed) {
      slot.end({ v: LOCAL_API_VERSION, kind: 'end', reason: 'shutdown' });
    } else {
      const snapshot = this.readSnapshot();
      const key = stateChangeKey(snapshot);
      slot.pushState(snapshot, key);
      this.subscribers.add(slot);
    }

    const release = (): void => {
      this.subscribers.delete(slot);
      slot.abort();
    };

    return {
      [Symbol.asyncIterator]() {
        return this;
      },
      next: () => slot.next(),
      return: async () => {
        release();
        return { done: true, value: undefined };
      },
      throw: async () => {
        release();
        return { done: true, value: undefined };
      },
    };
  }

  /** Terminates all open subscribers cleanly with `{ kind: 'end', reason: 'shutdown' }`. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    const shutdownFrame: LocalStateFrame = {
      v: LOCAL_API_VERSION,
      kind: 'end',
      reason: 'shutdown',
    };
    for (const subscriber of this.subscribers) {
      subscriber.end(shutdownFrame);
    }
    this.subscribers.clear();
  }
}

/** Projects non-volatile agent state into one self-contained `/wire/state` frame. */
export function projectDoorStateSnapshot(input: {
  readonly config: NodeConfig;
  readonly lanes: ReadonlyArray<{
    readonly lane: LocalStateLane;
    readonly nodes: readonly Presence[];
  }>;
  readonly topicDeclarations: TopicDeclarationsStatus;
  readonly serviceDeclarations: ServiceDeclarationsStatus;
  readonly bundle: FleetNodeStatus;
  readonly devices: DeviceRevocationStatus | undefined;
}): LocalStateSnapshot {
  const { config, lanes, topicDeclarations, serviceDeclarations, bundle, devices } =
    input;
  const mergedNodes = new Map<string, Presence>();
  const onlineLanes = new Map<string, Set<string>>();
  for (const entry of lanes) {
    for (const presence of entry.nodes) {
      const current = mergedNodes.get(presence.nodeId);
      if (current === undefined) {
        mergedNodes.set(presence.nodeId, {
          ...presence,
          country: presence.country ?? null,
        });
      } else {
        mergedNodes.set(presence.nodeId, mergePresence(current, presence));
      }
      if (presence.online) {
        const set = onlineLanes.get(presence.nodeId) ?? new Set<string>();
        set.add(entry.lane.id);
        onlineLanes.set(presence.nodeId, set);
      }
    }
  }
  const nodes: LocalStateNode[] = [...mergedNodes.values()]
    .sort((left, right) => left.nodeId.localeCompare(right.nodeId))
    .map((presence) => ({
      ...presence,
      lanes: [...(onlineLanes.get(presence.nodeId) ?? [])].sort(),
    }));

  return {
    v: LOCAL_API_VERSION,
    nodeId: config.nodeId,
    version: RELEASE_VERSION,
    serves: config.serves,
    connected: lanes.some((entry) => entry.lane.connected),
    lanes: lanes.map((entry) => entry.lane),
    nodes,
    allow: Object.entries(config.allow)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([name, profile]) => ({
        name,
        path: profile.bin,
        present: existsSync(profile.bin),
        cwd: profile.cwd ?? null,
        cwdPresent: profile.cwd === undefined || existsSync(profile.cwd),
        callerArgs: profile.callerArgs.mode,
        stdin: profile.stdin.mode,
        timeoutMs: profile.timeoutMs,
        outputBytes: profile.outputBytes,
        concurrency: profile.concurrency,
      })),
    streams: Object.entries(config.streams)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([name, profile]) => ({
        name,
        path: profile.bin,
        present: existsSync(profile.bin),
        cwd: profile.cwd ?? null,
        cwdPresent: profile.cwd === undefined || existsSync(profile.cwd),
        format: profile.format.mode,
        stableCursor: profile.format.mode === 'ndjson' && profile.format.stableCursor,
        timeoutMs: profile.timeoutMs,
        maxBytes: profile.maxBytes,
        concurrency: profile.concurrency,
      })),
    events: {
      publish: [...config.events.publish].sort(),
      subscribe: [...config.events.subscribe].sort(),
      namespaces: {
        publish: [...config.events.namespaces.publish].sort(),
        subscribe: [...config.events.namespaces.subscribe].sort(),
      },
      declarations: topicDeclarations,
    },
    services: {
      namespaces: [...config.services.namespaces].sort(),
      declarations: serviceDeclarations,
    },
    bundle: {
      copy: bundle.copy,
      serial: bundle.serial,
      issuedAt: bundle.issuedAt,
      signer: bundle.signer,
      config: bundle.config,
      detail: bundle.detail,
      lanes: bundle.lanes.map(({ lane, serial, detail }) => ({ lane, serial, detail })),
    },
    admission: {
      maxInflight: config.admission.maxInflight,
      maxCallsPerMinute: config.admission.maxCallsPerMinute,
      maxStreamProducers: config.admission.maxStreamProducers,
      maxStreamConsumers: config.admission.maxStreamConsumers,
      maxStreamBufferedBytes: config.admission.maxStreamBufferedBytes,
      maxEventSubscriptions: config.admission.maxEventSubscriptions,
      maxPendingPublishes: config.admission.maxPendingPublishes,
      maxPublishesPerMinute: config.admission.maxPublishesPerMinute,
    },
    ...(devices === undefined ? {} : { devices }),
  };
}

interface LocalStateSource {
  followState(): AsyncIterableIterator<LocalStateFrame>;
}

/** Mounts `POST /wire/state` as a declared StitchKit NDJSON stream service on the local door. */
export function createStateDoorService(source: LocalStateSource) {
  return implement(stateDoorContract, {
    state: ({ signal }) => {
      const stream = source.followState();
      endOnDeparture(signal, stream);
      return {
        [Symbol.asyncIterator]: async function* () {
          let ended = false;
          for await (const frame of stream) {
            if (frame.kind === 'end') ended = true;
            yield frame;
          }
          if (!ended && !signal.aborted) {
            yield { v: LOCAL_API_VERSION, kind: 'end', reason: 'shutdown' } as const;
          }
        },
      };
    },
  });
}
