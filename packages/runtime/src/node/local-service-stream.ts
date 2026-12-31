import type { BoundedAdmission } from 'stitchkit/application';
import type { LocalStreamRequest } from '../../../contracts/src/door/requests.ts';
import {
  DEFAULT_STREAM_SLOW_CONSUMER_TIMEOUT_MS,
  MAX_STREAM_CHUNK_BYTES,
  MAX_STREAM_TOTAL_BYTES,
  MAX_STREAM_WINDOW_BYTES,
} from '../../../contracts/src/protocol/bounds.ts';
import {
  capacityRefusal,
  policyRefusal,
  transportFailure,
} from '../../../contracts/src/protocol/failure.ts';
import { nowIso } from '../../../contracts/src/protocol/identity.ts';
import type {
  StreamInvoke,
  StreamLimits,
} from '../../../contracts/src/protocol/stream.ts';
import type { CallerProcess } from '../../../contracts/src/service/contracts.ts';
import type { ServicePolicy } from '../../../contracts/src/service/policy-schema.ts';
import type { NodeConfig } from '../config/node.ts';
import type { ServiceExecutor } from '../service/executor.ts';
import { isServiceStreamStillAuthorized } from '../service/policy.ts';
import type { ExecutionAdmission } from './admission.ts';
import { LOCAL_STREAM_CONSUMER_LIMIT_DETAIL } from './lane-stream.ts';
import { StreamConsumer, type StreamConsumerEvent } from './stream-consumer.ts';
import { serviceStreamAdmissionKey } from './stream-producer.ts';
import { ProducerSession } from './stream-producer-session.ts';

interface ActiveLocalStream {
  readonly consumer: StreamConsumer;
  readonly producer: ProducerSession;
  done: Promise<void>;
}

/**
 * In-memory coordinator for service streams addressed to this serving node.
 *
 * Reuses the exact `StreamConsumer`, `ProducerSession` and `ServiceExecutor` machinery of a remote
 * stream so authorization, descriptor preflight, limits, credit backpressure, cancellation and
 * shutdown draining stay identical without crossing a broker lane.
 */
export class LocalServiceStreamCoordinator {
  private readonly sessions = new Map<string, ActiveLocalStream>();
  private closed = false;

  private defaultTimeoutMs: number;

  constructor(
    private readonly config: NodeConfig,
    private readonly serviceExecutor: Pick<ServiceExecutor, 'openStream'>,
    private readonly consumerSlots: BoundedAdmission,
    private readonly streamAdmission: ExecutionAdmission,
    private readonly slowConsumerTimeoutMs = DEFAULT_STREAM_SLOW_CONSUMER_TIMEOUT_MS,
  ) {
    this.defaultTimeoutMs = config.defaultTimeoutMs;
  }

  updateDefaultTimeoutMs(timeoutMs: number): void {
    this.defaultTimeoutMs = timeoutMs;
  }

  open(
    request: Extract<LocalStreamRequest, { source: { kind: 'service' } }>,
    callerProcess?: CallerProcess,
  ): AsyncIterableIterator<StreamConsumerEvent> {
    const streamId = crypto.randomUUID();
    if (this.closed) {
      const closedConsumer = new StreamConsumer(
        streamId,
        this.config.nodeId,
        this.config.admission.maxStreamBufferedBytes,
        {
          window: async () => ({ ok: false, detail: 'agent is shutting down' }),
          cancel: async () => ({ ok: true, detail: '' }),
        },
        () => {},
      );
      closedConsumer.pushFailure(
        {
          streamId,
          from: this.config.nodeId,
          // Pre-dispatch refusal: nothing reached the owner, so delivery must stay `not-dispatched`.
          ...transportFailure('no-connected-lane', 'agent is shutting down'),
          reason: 'disconnect',
        },
        'not-dispatched',
      );
      return closedConsumer;
    }

    const consumerSlot = this.consumerSlots.acquire();
    let consumerClosed = false;
    let producerDone = false;
    let active: ActiveLocalStream | null = null;
    const releaseConsumerSlot = (): void => {
      if (consumerClosed) return;
      consumerClosed = true;
      if (consumerSlot.outcome === 'leased') consumerSlot.lease.release();
    };

    const consumer = new StreamConsumer(
      streamId,
      this.config.nodeId,
      this.config.admission.maxStreamBufferedBytes,
      {
        window: async (window) => {
          if (producerDone || active === null)
            return { ok: false, detail: 'stream is no longer active' };
          active.producer.addCredit(window.creditBytes);
          return { ok: true, detail: '' };
        },
        cancel: async () => {
          if (active === null) return { ok: true, detail: '' };
          await active.producer.cancel('cancelled', false);
          await active.done;
          return { ok: true, detail: '' };
        },
      },
      releaseConsumerSlot,
    );

    if (consumerSlot.outcome === 'refused') {
      consumer.pushFailure(
        {
          streamId,
          from: this.config.nodeId,
          ...capacityRefusal(LOCAL_STREAM_CONSUMER_LIMIT_DETAIL),
          reason: 'limit',
        },
        'not-dispatched',
      );
      return consumer;
    }

    const producerLease = this.streamAdmission.acquire(
      serviceStreamAdmissionKey(request.source.service),
    );
    if (!producerLease.accepted) {
      // Pushing failure triggers `releaseConsumerSlot` through `StreamConsumer`'s `onDone`.
      consumer.pushFailure(
        {
          streamId,
          from: this.config.nodeId,
          ...producerLease.refused,
          reason: 'limit',
        },
        'not-dispatched',
      );
      return consumer;
    }

    const maxWindowBytes = Math.min(
      this.config.admission.maxStreamBufferedBytes,
      MAX_STREAM_WINDOW_BYTES,
    );
    const limits: StreamLimits = {
      maxChunkBytes: MAX_STREAM_CHUNK_BYTES,
      maxWindowBytes,
      maxStreamBytes: MAX_STREAM_TOTAL_BYTES,
      slowConsumerTimeoutMs: this.slowConsumerTimeoutMs,
    };
    const invoke: StreamInvoke = {
      open: {
        streamId,
        ts: nowIso(),
        from: this.config.nodeId,
        to: request.to,
        source: request.source,
        ...(callerProcess === undefined ? {} : { callerProcess }),
        timeoutMs: request.timeoutMs ?? this.defaultTimeoutMs,
        requestedWindowBytes: maxWindowBytes,
      },
      limits,
    };

    const producer = new ProducerSession(
      invoke,
      null,
      this.serviceExecutor,
      {
        chunk: async (chunk) => {
          if (consumerClosed) return { ok: false, detail: 'stream is no longer active' };
          consumer.pushChunk(chunk);
          return consumerClosed
            ? { ok: false, detail: 'local stream consumer rejected chunk' }
            : { ok: true, detail: '' };
        },
        end: async (end) => {
          if (consumerClosed) return { ok: false, detail: 'stream is no longer active' };
          consumer.pushEnd(end);
          return { ok: true, detail: '' };
        },
        error: async (error) => {
          if (consumerClosed) return { ok: false, detail: 'stream is no longer active' };
          consumer.pushFailure(error);
          return { ok: true, detail: '' };
        },
      },
      producerLease.release,
      () => {
        producerDone = true;
        if (this.sessions.get(streamId)?.producer === producer)
          this.sessions.delete(streamId);
      },
    );

    const entry: ActiveLocalStream = { consumer, producer, done: Promise.resolve() };
    active = entry;
    // Grant initial consumer window before starting the producer so a fast preflight refusal
    // cannot settle before `consumer.start()` runs its initial window grant.
    void consumer.start(limits);
    entry.done = producer.run();
    if (!producerDone) this.sessions.set(streamId, entry);
    return consumer;
  }

  /** Aborts active loopback service streams whose binding or grant disappeared from `policy`. */
  revokeDisallowed(policy: ServicePolicy): void {
    for (const entry of [...this.sessions.values()]) {
      const open = entry.producer.open;
      if (open.source.kind !== 'service') continue;
      if (
        isServiceStreamStillAuthorized(policy, this.config.nodeId, {
          from: open.from,
          to: open.to,
          device: open.device,
          source: open.source,
        })
      )
        continue;
      entry.consumer.abort({
        streamId: entry.consumer.streamId,
        from: this.config.nodeId,
        ...policyRefusal('service grant was revoked while stream was open'),
        reason: 'error',
      });
      void entry.producer.cancel('cancelled', false);
    }
  }

  /**
   * Synchronously stops new local streams, aborts active consumers and cancels active producers
   * before awaiting every running `ProducerSession` to release its owner response and admission lease.
   */
  drain(): Promise<void> {
    this.closed = true;
    const entries = [...this.sessions.values()];
    const cancels: Promise<void>[] = [];
    for (const entry of entries) {
      entry.consumer.abort({
        streamId: entry.consumer.streamId,
        from: this.config.nodeId,
        ...transportFailure('lane-lost-after-dispatch', 'agent is shutting down'),
        reason: 'disconnect',
      });
      cancels.push(entry.producer.cancel('cancelled', false));
    }
    return Promise.allSettled([...cancels, ...entries.map((entry) => entry.done)]).then(
      () => {},
    );
  }
}
