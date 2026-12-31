import { LOCAL_API_VERSION } from '../../contracts/src/door/common.ts';
import { classifyWireFailure } from '../../contracts/src/failure-classification.ts';
import type { ServiceCall } from '../../contracts/src/service/contracts.ts';
import type { ServiceDescriptor } from '../../contracts/src/service/policy-schema.ts';
import type { ServiceRequestOptions, WireClient } from './client.ts';
import { WireClientError } from './errors.ts';

export type ServiceInvoke = WireClient['invokeService'];
export type ServiceInvokeResult = Awaited<ReturnType<ServiceInvoke>>;

/** Default maximum number of waiting calls queued per `(to, service)` lane (and globally). */
export const DEFAULT_SERVICE_CALL_QUEUE_MAX_WAITING = 256;

const DEFAULT_CAPACITY_RETRY_AFTER_MS = 1_000;

export interface ServiceCallQueueTarget {
  readonly to: string;
  readonly service: string;
  readonly operation?: string;
  readonly traceId?: string;
}

export interface ServiceCallQueueRunOptions {
  readonly signal?: AbortSignal;
}

export interface ServiceCallQueueObservation {
  readonly to: string;
  readonly service: string;
  readonly operation: string;
  readonly traceId: string;
  readonly activeAtEntry: number;
  readonly waitingAtEntry: number;
  readonly queueWaitMs: number;
  readonly invocationMs: number | null;
  readonly durationMs: number;
  readonly outcome: 'response' | 'failure';
  readonly code?: string;
  readonly delivery?: string;
  readonly cancellationOrigin?: WireClientError['metadata']['cancellationOrigin'];
  readonly local?: WireClientError['metadata']['timing'];
}

export interface ServiceCallQueueLaneSnapshot {
  readonly to: string;
  readonly service: string;
  readonly active: number;
  readonly waiting: number;
}

export interface ServiceCallQueueSnapshot {
  readonly globalActive: number;
  readonly globalWaiting: number;
  readonly lanes: readonly ServiceCallQueueLaneSnapshot[];
}

export interface ServiceCallQueueOptions {
  /**
   * Known service descriptors whose `maxInflight` caps concurrent calls per `(to, service)` pair.
   * Services not present in `descriptors` (and returning `undefined` from `limitOf`) pass through
   * without an invented per-service ceiling.
   */
  readonly descriptors?: readonly Pick<ServiceDescriptor, 'service' | 'maxInflight'>[];
  /** Custom per-`(service, to)` concurrency ceiling; takes precedence over `descriptors`. */
  readonly limitOf?: (service: string, to: string) => number | undefined;
  /** Optional global concurrency ceiling across all `(to, service)` pairs sharing this queue. */
  readonly maxConcurrent?: number;
  /**
   * Maximum waiting calls allowed per `(to, service)` lane (and globally when only `maxConcurrent`
   * applies). Excess calls fail immediately with `capacity` (`not-dispatched`). Defaults to 256.
   */
  readonly maxWaiting?: number;
  /**
   * Optional maximum milliseconds a call may wait in the queue for a free slot. On expiry the call
   * is removed from the queue and settles with `capacity` without reaching the node. When omitted,
   * queue waiting is bounded only by `options.signal`.
   */
  readonly maxWaitMs?: number;
  /**
   * Optional telemetry hook invoked once every call settles (queued, refused, or dispatched).
   * Synchronous throws and rejected promises from `onObserve` are isolated so telemetry never
   * discards or overwrites a confirmed service reply or transport error.
   */
  readonly onObserve?: (observation: ServiceCallQueueObservation) => void;
}

export interface ServiceCallQueue {
  /**
   * Waits for an admission slot on `(target.to, target.service)` (respecting `maxConcurrent`,
   * descriptor limits, `maxWaiting`, `maxWaitMs` and `options.signal`), then executes `work` while
   * holding that slot until completion. Rejects with `WireClientError` (`delivery: 'not-sent'`) on
   * queue capacity refusal or wait cancellation without invoking `work`.
   */
  run<T>(
    target: ServiceCallQueueTarget,
    work: () => Promise<T> | T,
    options?: ServiceCallQueueRunOptions,
  ): Promise<T>;
  invoke(
    invoke: ServiceInvoke,
    call: ServiceCall,
    options?: ServiceRequestOptions,
  ): Promise<ServiceInvokeResult>;
  /** Returns a shallow wrapper around `client` whose `invokeService` runs through this queue. */
  wrap<T extends Pick<WireClient, 'invokeService'>>(client: T): T;
  /** Live counts of active and queued calls across all lanes. */
  snapshot(): ServiceCallQueueSnapshot;
}

export type ObservedOutcome = Pick<
  ServiceCallQueueObservation,
  'outcome' | 'code' | 'delivery' | 'cancellationOrigin' | 'local'
>;

export function assertPositiveInt(value: number, label: string): number {
  if (!Number.isInteger(value) || value < 1) {
    throw new RangeError(`${label} must be a positive integer`);
  }
  return value;
}

export function assertNonNegativeInt(value: number, label: string): number {
  if (!Number.isInteger(value) || value < 0) {
    throw new RangeError(`${label} must be a non-negative integer`);
  }
  return value;
}

export function localQueueFailure(
  code: 'capacity' | 'cancelled',
  traceId: string,
  detail: string,
): ServiceInvokeResult {
  return {
    v: LOCAL_API_VERSION,
    traceId,
    outcome: {
      status: 'failure',
      code,
      delivery: 'not-dispatched',
      retryAfterMs: code === 'capacity' ? DEFAULT_CAPACITY_RETRY_AFTER_MS : null,
      refusal: code === 'capacity' ? 'capacity' : 'none',
      detail,
      transportCause: null,
      ...(code === 'cancelled' ? { cancellationOrigin: 'caller-abort' as const } : {}),
    },
  };
}

export function emitObservation(
  onObserve: ((observation: ServiceCallQueueObservation) => void) | undefined,
  observation: ServiceCallQueueObservation,
): void {
  if (onObserve === undefined) return;
  try {
    const returned: unknown = onObserve(observation);
    if (
      (typeof returned === 'object' || typeof returned === 'function') &&
      returned !== null &&
      'then' in returned &&
      typeof returned.then === 'function'
    ) {
      // Absorb asynchronous observer rejections so telemetry never raises an unhandled rejection.
      void Promise.resolve(returned).then(undefined, () => {});
    }
  } catch {
    // Telemetry errors are intentionally isolated from confirmed service replies and wire errors.
  }
}

export function outcomeFromError(error: unknown): ObservedOutcome {
  if (error instanceof WireClientError) {
    return {
      outcome: 'failure',
      code: error.code,
      delivery: error.delivery,
      ...(error.metadata.cancellationOrigin === undefined
        ? {}
        : { cancellationOrigin: error.metadata.cancellationOrigin }),
      ...(error.metadata.timing === undefined ? {} : { local: error.metadata.timing }),
    };
  }
  const classified = classifyWireFailure(error);
  if (classified !== undefined) {
    return {
      outcome: 'failure',
      code: classified.code,
      delivery: classified.delivery,
    };
  }
  return { outcome: 'failure' };
}
