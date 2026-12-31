import { createBoundedAdmission } from 'stitchkit/application';
import type { LocalEventPublish } from '../../../contracts/src/door/requests.ts';
import type {
  LocalEventDeliveryCounts,
  LocalEventPublishResult,
} from '../../../contracts/src/door/results.ts';
import { MAX_EVENT_BYTES } from '../../../contracts/src/protocol/bounds.ts';
import {
  type EventAck,
  type EventPublish,
  rejectedEventAck,
} from '../../../contracts/src/protocol/event.ts';
import {
  capacityRefusal,
  transportFailure,
  unclassifiedFailure,
} from '../../../contracts/src/protocol/failure.ts';
import type { NodeConfig } from '../config/node.ts';
import type { LaneAgent } from './agent-contract.ts';
import { eventTopicRefusal, type TopicAllowance } from './event-policy.ts';
import type { ConnectedLaneSelection } from './lane-routing.ts';
import type { LocalEventBus } from './local-events.ts';
import { firstAcceptedPublish } from './publish-fanout.ts';

/** One checked envelope is reused by every physical lane and the local source. */
export function prepareEventPublish(
  nodeId: string,
  request: LocalEventPublish,
): EventPublish {
  const bytes = Buffer.from(request.data, 'utf8');
  // `LocalEventPublishSchema` already validated request fields at door ingress; enforce the exact
  // UTF-8 byte bounds here so direct callers cannot construct empty or oversized wire frames.
  if (bytes.byteLength < 1 || bytes.byteLength > MAX_EVENT_BYTES) {
    throw new RangeError(
      `event payload byte length ${bytes.byteLength} outside 1..${MAX_EVENT_BYTES}`,
    );
  }
  return {
    topic: request.topic,
    producer: nodeId,
    bootId: request.bootId,
    seq: request.seq,
    observedAt: request.observedAt,
    cursor: request.cursor,
    encoding: 'base64',
    data: bytes.toString('base64'),
    bytes: bytes.byteLength,
  };
}

/** The caller withdrew before the event left this node. */
function withdrawnBeforeDispatch(): EventAck {
  return rejectedEventAck(
    unclassifiedFailure('cancelled', 'the caller withdrew before publish dispatch'),
  );
}

/** Truthful offline publish detail distinguishing accepted local queues from overflowed ones. */
function offlinePublishDetail({ accepted, dropped }: LocalEventDeliveryCounts): string {
  const base = 'no broker lane connected before publish dispatch deadline';
  if (accepted === 0 && dropped === 0) return base;
  if (accepted > 0 && dropped === 0)
    return `${base}; delivered to ${accepted} local subscriber(s)`;
  if (accepted === 0 && dropped > 0)
    return `${base}; dropped for ${dropped} full local queue(s)`;
  return `${base}; delivered to ${accepted} local subscriber(s), dropped for ${dropped} full local queue(s)`;
}

/** One bounded pre-dispatch gate. Physical lane admissions own work after the single handoff. */
export class MultiHomePublisher {
  private readonly waiting;

  constructor(
    private readonly nodeId: string,
    private readonly selector: {
      selectConnected(
        timeoutMs: number,
        signal?: AbortSignal,
      ): Promise<ConnectedLaneSelection<Pick<LaneAgent, 'publishEvent'>>>;
    },
    private readonly localBus: LocalEventBus,
    private readonly admission: NodeConfig['admission'],
    private allowance: TopicAllowance,
  ) {
    // The node's whole publish budget — pending count and rate — is decided here, before the event
    // reaches anyone. A physical lane keeps only its own pending bound: a rate counted per lane
    // would refuse after local delivery had already happened, and with several lanes one lane's
    // count is not the node's.
    this.waiting = createBoundedAdmission({
      policy: {
        global: {
          maxConcurrent: admission.maxPendingPublishes,
          rate: { limit: admission.maxPublishesPerMinute, intervalMs: 60_000 },
        },
      },
    });
  }

  async publish(
    request: LocalEventPublish,
    signal?: AbortSignal,
  ): Promise<LocalEventPublishResult> {
    const denied = eventTopicRefusal(this.allowance, request.topic, 'publish');
    if (denied !== null) return rejectedEventAck(denied);
    if (signal?.aborted === true) return withdrawnBeforeDispatch();
    const event = prepareEventPublish(this.nodeId, request);
    const admitted = this.waiting.acquire();
    if (admitted.outcome === 'refused') {
      return rejectedEventAck(
        capacityRefusal(
          admitted.reason === 'global-rate'
            ? 'node publish rate limit reached'
            : 'node pending publish wait limit reached',
          admitted.retryAfterMs ?? null,
        ),
      );
    }
    // Local subscribers hear an event once the NODE has admitted it (pending and rate limits above):
    // a node refusal reaches nobody. What a broker decides afterwards does not gate this delivery —
    // local delivery exists so that a node's own readers never wait for a broker, and a refusal
    // from one broker says nothing about the others. The publisher is told the broker's answer;
    // the local readers have the event regardless.
    const local = this.localBus.publish(event);
    try {
      const selected = await this.selector.selectConnected(
        this.admission.publishAckTimeoutMs,
        signal,
      );
      if (selected.state === 'aborted') return withdrawnBeforeDispatch();
      if (selected.state === 'selected') {
        // Re-check policy after awaiting a connected lane so a topic revoked in flight is not sent.
        const revoked = eventTopicRefusal(this.allowance, request.topic, 'publish');
        if (revoked !== null) return rejectedEventAck(revoked);
        return firstAcceptedPublish(
          selected.lanes.map((lane) => lane.publishEvent(event, signal)),
          signal,
        );
      }
      // Broker is unavailable: settle the in-memory local fan-out (purely non-blocking microtasks)
      // so the offline answer reports actual queue acceptance vs drops rather than lane count.
      const localDelivery = await local.settled();
      const detail = offlinePublishDetail(localDelivery);
      return {
        ...rejectedEventAck(transportFailure(selected.cause, detail)),
        localDelivery,
      };
    } finally {
      admitted.lease.release();
    }
  }

  updateAllowance(allowance: TopicAllowance): void {
    this.allowance = allowance;
  }

  stopAdmission(): void {
    this.waiting.stopAdmission();
  }

  async drain(): Promise<void> {
    await this.waiting.drain();
  }

  get pending(): number {
    return this.waiting.getSnapshot().active;
  }
}
