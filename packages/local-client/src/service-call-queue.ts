import { AsyncLocalStorage } from 'node:async_hooks';
import type { ServiceCall } from '../../contracts/src/service/contracts.ts';
import type { WireClient } from './client.ts';
import { WireClientError } from './errors.ts';
import {
  assertNonNegativeInt,
  assertPositiveInt,
  DEFAULT_SERVICE_CALL_QUEUE_MAX_WAITING,
  emitObservation,
  localQueueFailure,
  type ObservedOutcome,
  outcomeFromError,
  type ServiceCallQueue,
  type ServiceCallQueueOptions,
  type ServiceCallQueueRunOptions,
  type ServiceCallQueueSnapshot,
  type ServiceCallQueueTarget,
} from './service-call-queue-support.ts';

interface HeldSlot {
  readonly key: string;
  active: boolean;
}

interface LaneState {
  readonly to: string;
  readonly service: string;
  active: number;
  waiting: number;
}

interface QueueWaiter {
  readonly key: string;
  readonly lane: LaneState;
  readonly laneLimit: number;
  admit(): void;
}

/**
 * Process-local, cancellable FIFO admission queue for service calls and outer client work.
 *
 * Use `queue.run({ to, service }, () => contractClient.read(...), { signal })` around StitchKit
 * contract clients so each request's timeout starts only after a queue slot is acquired. Use
 * `queue.invoke` / `queue.wrap` for direct `WireClient.invokeService` callers. Both share one
 * admission core; calling a wrapped client on the same `(to, service)` lane inside `queue.run`
 * counts the held slot once instead of deadlocking.
 */
export function createServiceCallQueue(
  options: ServiceCallQueueOptions = {},
): ServiceCallQueue {
  const globalLimit =
    options.maxConcurrent === undefined
      ? Number.POSITIVE_INFINITY
      : assertPositiveInt(options.maxConcurrent, 'maxConcurrent');
  const maxWaiting = assertNonNegativeInt(
    options.maxWaiting ?? DEFAULT_SERVICE_CALL_QUEUE_MAX_WAITING,
    'maxWaiting',
  );
  const maxWaitMs =
    options.maxWaitMs === undefined
      ? undefined
      : assertPositiveInt(options.maxWaitMs, 'maxWaitMs');
  const declaredLimits = new Map<string, number>();
  for (const descriptor of options.descriptors ?? []) {
    declaredLimits.set(
      descriptor.service,
      assertPositiveInt(
        descriptor.maxInflight,
        `descriptor '${descriptor.service}' maxInflight`,
      ),
    );
  }
  const resolveLaneLimit = (service: string, to: string): number => {
    const custom = options.limitOf?.(service, to);
    if (custom !== undefined) {
      return assertPositiveInt(custom, `limitOf('${service}', '${to}')`);
    }
    return declaredLimits.get(service) ?? Number.POSITIVE_INFINITY;
  };

  const lanes = new Map<string, LaneState>();
  const waiters: QueueWaiter[] = [];
  const activeContext = new AsyncLocalStorage<readonly HeldSlot[]>();
  // Tags admission/cancel errors created by this queue itself so `invoke` can translate them into
  // `ServiceInvokeResult` without swallowing transport errors thrown by the caller's `invokeFn`.
  const queueOwnedErrors = new WeakMap<
    WireClientError,
    { readonly code: 'capacity' | 'cancelled'; readonly detail: string }
  >();
  let globalActive = 0;

  const getOrCreateLane = (key: string, to: string, service: string): LaneState => {
    let lane = lanes.get(key);
    if (lane === undefined) {
      lane = { to, service, active: 0, waiting: 0 };
      lanes.set(key, lane);
    }
    return lane;
  };

  const cleanupLane = (key: string, lane: LaneState): void => {
    if (lane.active === 0 && lane.waiting === 0 && lanes.get(key) === lane) {
      lanes.delete(key);
    }
  };

  const canAdmit = (lane: LaneState, laneLimit: number): boolean =>
    globalActive < globalLimit && lane.active < laneLimit;

  const drainWaiters = (): void => {
    // Scan in strict FIFO order and admit every waiter whose global and per-lane budgets allow.
    // Transfer the slot atomically before waking the waiter so no synchronous entrant can steal it.
    let index = 0;
    while (index < waiters.length) {
      if (globalActive >= globalLimit) break;
      const waiter = waiters[index];
      if (waiter !== undefined && canAdmit(waiter.lane, waiter.laneLimit)) {
        waiters.splice(index, 1);
        waiter.lane.waiting = Math.max(0, waiter.lane.waiting - 1);
        globalActive += 1;
        waiter.lane.active += 1;
        waiter.admit();
        continue;
      }
      index += 1;
    }
  };

  const enqueueWaiter = (
    key: string,
    lane: LaneState,
    laneLimit: number,
    signal: AbortSignal | undefined,
  ): Promise<'admitted' | 'cancelled' | 'timed-out'> => {
    if (signal?.aborted) return Promise.resolve('cancelled');
    return new Promise<'admitted' | 'cancelled' | 'timed-out'>((resolve) => {
      let settled = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const removeWaiter = (): void => {
        const idx = waiters.indexOf(waiter);
        if (idx >= 0) {
          waiters.splice(idx, 1);
          lane.waiting = Math.max(0, lane.waiting - 1);
          cleanupLane(key, lane);
        }
      };
      const cleanup = (): void => {
        if (timer !== undefined) {
          clearTimeout(timer);
          timer = undefined;
        }
        signal?.removeEventListener('abort', onAbort);
      };
      const onAbort = (): void => {
        if (settled) return;
        settled = true;
        cleanup();
        removeWaiter();
        resolve('cancelled');
      };
      const waiter: QueueWaiter = {
        key,
        lane,
        laneLimit,
        admit: () => {
          if (settled) return;
          settled = true;
          cleanup();
          resolve('admitted');
        },
      };
      lane.waiting += 1;
      waiters.push(waiter);
      signal?.addEventListener('abort', onAbort, { once: true });
      if (maxWaitMs !== undefined) {
        // Unreferenced timer enforces the caller's queue wait ceiling without blocking process exit.
        timer = setTimeout(() => {
          if (settled) return;
          settled = true;
          cleanup();
          removeWaiter();
          resolve('timed-out');
        }, maxWaitMs);
        timer.unref();
      }
    });
  };

  const makeQueueError = (
    code: 'capacity' | 'cancelled',
    detail: string,
    traceId: string,
  ): WireClientError => {
    const error = new WireClientError(code, detail, 'not-sent', {
      traceId,
      ...(code === 'cancelled' ? { cancellationOrigin: 'caller-abort' as const } : {}),
    });
    queueOwnedErrors.set(error, { code, detail });
    return error;
  };

  const runCore = async <T>(
    target: ServiceCallQueueTarget,
    work: () => Promise<T> | T,
    runOptions: ServiceCallQueueRunOptions | undefined,
    describeResult?: (value: T) => ObservedOutcome,
  ): Promise<T> => {
    const laneLimit = resolveLaneLimit(target.service, target.to);
    const bounded = Number.isFinite(laneLimit) || Number.isFinite(globalLimit);
    const started = performance.now();
    const traceId = target.traceId ?? crypto.randomUUID();
    const operation = target.operation ?? 'run';
    const key = `${target.to}\u0000${target.service}`;
    const existingLane = lanes.get(key);
    const activeAtEntry = existingLane?.active ?? 0;
    const waitingAtEntry = existingLane?.waiting ?? 0;
    const heldSlots = (activeContext.getStore() ?? []).filter((slot) => slot.active);
    const reentrantSameLane = heldSlots.some((slot) => slot.key === key);
    const holdsAnyActiveSlot = heldSlots.length > 0;

    let lane: LaneState | null = null;
    let acquired = false;
    let ownSlot: HeldSlot | null = null;
    let invokeStarted: number | null = null;
    let observedOutcome: ObservedOutcome = { outcome: 'failure' };

    try {
      if (runOptions?.signal?.aborted) {
        throw makeQueueError(
          'cancelled',
          'service call cancelled before dispatch',
          traceId,
        );
      }

      if (bounded && !reentrantSameLane) {
        lane = getOrCreateLane(key, target.to, target.service);
        if (canAdmit(lane, laneLimit)) {
          globalActive += 1;
          lane.active += 1;
          acquired = true;
          ownSlot = { key, active: true };
        } else if (holdsAnyActiveSlot) {
          // A caller currently holding an active slot on this queue must never block waiting for
          // another slot (prevents self-deadlock under maxConcurrent and AB/BA cross-lane deadlock).
          cleanupLane(key, lane);
          throw makeQueueError(
            'capacity',
            `re-entrant call on the same ServiceCallQueue for '${target.to}/${target.service}' cannot wait while holding another active slot`,
            traceId,
          );
        } else {
          const queueCount = Number.isFinite(laneLimit) ? lane.waiting : waiters.length;
          if (queueCount >= maxWaiting) {
            cleanupLane(key, lane);
            throw makeQueueError(
              'capacity',
              `service call waiting queue is full (max ${maxWaiting})`,
              traceId,
            );
          }
          const waitResult = await enqueueWaiter(
            key,
            lane,
            laneLimit,
            runOptions?.signal,
          );
          if (waitResult === 'timed-out') {
            throw makeQueueError(
              'capacity',
              `service call queue wait exceeded maxWaitMs (${maxWaitMs}ms)`,
              traceId,
            );
          }
          if (waitResult === 'cancelled') {
            throw makeQueueError(
              'cancelled',
              'service call cancelled while waiting for a slot',
              traceId,
            );
          }
          acquired = true;
          ownSlot = { key, active: true };
          // Guard against abort firing in the microtask between slot transfer and resumption.
          if (runOptions?.signal?.aborted) {
            throw makeQueueError(
              'cancelled',
              'service call cancelled before dispatch',
              traceId,
            );
          }
        }
      }

      invokeStarted = performance.now();
      const result =
        ownSlot !== null
          ? await activeContext.run([...heldSlots, ownSlot], () => work())
          : await work();
      observedOutcome =
        describeResult === undefined ? { outcome: 'response' } : describeResult(result);
      return result;
    } catch (error) {
      observedOutcome = outcomeFromError(error);
      throw error;
    } finally {
      const ended = performance.now();
      if (ownSlot !== null) ownSlot.active = false;
      if (acquired && lane !== null) {
        globalActive = Math.max(0, globalActive - 1);
        lane.active = Math.max(0, lane.active - 1);
        cleanupLane(key, lane);
        drainWaiters();
      }
      emitObservation(options.onObserve, {
        to: target.to,
        service: target.service,
        operation,
        traceId,
        activeAtEntry,
        waitingAtEntry,
        queueWaitMs: (invokeStarted ?? ended) - started,
        invocationMs: invokeStarted === null ? null : ended - invokeStarted,
        durationMs: ended - started,
        ...observedOutcome,
      });
    }
  };

  const run: ServiceCallQueue['run'] = (target, work, runOptions) =>
    runCore(target, work, runOptions);

  const invoke: ServiceCallQueue['invoke'] = async (invokeFn, call, requestOptions) => {
    const traceId = call.traceId ?? crypto.randomUUID();
    const tracedCall: ServiceCall = { ...call, traceId };
    try {
      return await runCore(
        { to: call.to, service: call.service, operation: call.operation, traceId },
        () => invokeFn(tracedCall, requestOptions),
        requestOptions,
        (reply) => ({
          outcome: reply.outcome.status,
          delivery: reply.outcome.delivery,
          ...(reply.outcome.status === 'failure'
            ? {
                code: reply.outcome.code,
                ...(reply.outcome.cancellationOrigin === undefined
                  ? {}
                  : { cancellationOrigin: reply.outcome.cancellationOrigin }),
              }
            : {}),
        }),
      );
    } catch (error) {
      if (error instanceof WireClientError) {
        const owned = queueOwnedErrors.get(error);
        if (owned !== undefined) {
          return localQueueFailure(owned.code, traceId, owned.detail);
        }
      }
      throw error;
    }
  };

  return {
    run,
    invoke,
    wrap<T extends Pick<WireClient, 'invokeService'>>(client: T): T {
      const baseInvoke = client.invokeService.bind(client);
      return {
        ...client,
        invokeService: (call, requestOptions) => invoke(baseInvoke, call, requestOptions),
      };
    },
    snapshot(): ServiceCallQueueSnapshot {
      return {
        globalActive,
        globalWaiting: waiters.length,
        lanes: [...lanes.values()].map((entry) => ({
          to: entry.to,
          service: entry.service,
          active: entry.active,
          waiting: entry.waiting,
        })),
      };
    },
  };
}

/** Convenience wrapper applying a new [`ServiceCallQueue`] to `client.invokeService`. */
export function withServiceCallQueue<T extends Pick<WireClient, 'invokeService'>>(
  client: T,
  options?: ServiceCallQueueOptions,
): T {
  return createServiceCallQueue(options).wrap(client);
}
