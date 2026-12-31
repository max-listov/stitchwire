import { describe, expect, test } from 'bun:test';
import { createClient, defineContract } from 'stitchkit';
import { followLiveFeed, liveFeedStream } from 'stitchkit/live';
import { z } from 'zod';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import type { ServiceOutcome } from '../packages/contracts/src/service/contracts.ts';
import {
  classifyWireFailure,
  createServiceCallQueue,
  createServiceFetch,
  extractWireServiceError,
  followServiceStream,
  type StreamItem,
  serviceDescriptorFromContract,
  type WireClient,
  WireClientError,
  type WireFeed,
} from '../packages/local-client/src/index.ts';
import { until } from './support.ts';

const demoContract = defineContract(
  { prefix: '/demo', scope: 'public' },
  {
    read: {
      method: 'POST',
      path: '/read',
      effect: 'read',
      desc: 'Read one item',
      input: z.object({}),
      output: z.object({ n: z.number() }),
    },
    write: {
      method: 'POST',
      path: '/write',
      effect: 'write',
      desc: 'Write one item',
      input: z.object({}),
      output: z.object({ ok: z.boolean() }),
    },
  },
);

const demoDescriptor = serviceDescriptorFromContract(demoContract, {
  service: 'demo.q',
  revision: '1',
  maxInflight: 4,
});

function makeFailure(
  code: Extract<ServiceOutcome, { status: 'failure' }>['code'],
  delivery: Extract<ServiceOutcome, { status: 'failure' }>['delivery'] = 'not-dispatched',
): Awaited<ReturnType<WireClient['invokeService']>> {
  return {
    v: LOCAL_API_VERSION,
    traceId: crypto.randomUUID(),
    outcome: {
      status: 'failure',
      code,
      delivery,
      retryAfterMs: null,
      refusal: code === 'capacity' ? 'capacity' : code === 'denied' ? 'policy' : 'none',
      detail: `simulated ${code}`,
      transportCause: null,
    },
  };
}

function makeOk(payload: unknown): Awaited<ReturnType<WireClient['invokeService']>> {
  return {
    v: LOCAL_API_VERSION,
    traceId: crypto.randomUUID(),
    outcome: {
      status: 'response',
      delivery: 'received',
      httpStatus: 200,
      payload: JSON.stringify(payload),
    },
  };
}

function makeStreamFeed(items: readonly StreamItem[]): WireFeed<StreamItem> {
  let index = 0;
  let closed = false;
  return {
    close() {
      closed = true;
    },
    async next() {
      if (closed || index >= items.length) {
        return { done: true as const, value: undefined };
      }
      const value = items[index];
      index += 1;
      if (value === undefined) return { done: true as const, value: undefined };
      return { done: false as const, value };
    },
    async return() {
      closed = true;
      return { done: true as const, value: undefined };
    },
    [Symbol.asyncIterator]() {
      return this;
    },
  };
}

describe('ServiceCallQueue.run around StitchKit clients and arbitrary work', () => {
  test('queue.run starts StitchKit timeout after slot acquisition so all 3 sequential reads succeed once', async () => {
    const PER_CALL_MS = 180;
    const CLIENT_TIMEOUT_MS = 320; // 3 * 180ms = 540ms > 320ms if queue runs inside fetch.

    // Negative control: queueing inside fetch eats the outer StitchKit timeout on the 3rd call.
    let insideSent = 0;
    const innerQueue = createServiceCallQueue({ maxConcurrent: 1 });
    const insideClient = createClient(demoContract, {
      baseUrl: 'http://x.local',
      timeout: CLIENT_TIMEOUT_MS,
      fetch: createServiceFetch(
        {
          invokeService: (call, opts) =>
            innerQueue.invoke(
              async () => {
                insideSent += 1;
                await Bun.sleep(PER_CALL_MS);
                return makeOk({ n: insideSent });
              },
              call,
              opts,
            ),
          stream() {
            throw new Error('not used');
          },
        },
        { to: 'bravo', descriptor: demoDescriptor, baseUrl: 'http://x.local' },
      ),
    });
    const insideSettled = await Promise.allSettled([
      insideClient.read({}),
      insideClient.read({}),
      insideClient.read({}),
    ]);
    expect(
      insideSettled.filter((r) => r.status === 'rejected').length,
    ).toBeGreaterThanOrEqual(1);

    // Positive control: queue.run around the StitchKit call completes all 3, each sent once.
    let outerSent = 0;
    const outerQueue = createServiceCallQueue({ maxConcurrent: 1 });
    const outerClient = createClient(demoContract, {
      baseUrl: 'http://x.local',
      timeout: CLIENT_TIMEOUT_MS,
      fetch: createServiceFetch(
        {
          invokeService: async () => {
            outerSent += 1;
            await Bun.sleep(PER_CALL_MS);
            return makeOk({ n: outerSent });
          },
          stream() {
            throw new Error('not used');
          },
        },
        { to: 'bravo', descriptor: demoDescriptor, baseUrl: 'http://x.local' },
      ),
    });

    const results = await Promise.all([
      outerQueue.run({ to: 'bravo', service: 'demo.q' }, () => outerClient.read({})),
      outerQueue.run({ to: 'bravo', service: 'demo.q' }, () => outerClient.read({})),
      outerQueue.run({ to: 'bravo', service: 'demo.q' }, () => outerClient.read({})),
    ]);
    expect(results).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
    expect(outerSent).toBe(3);
    expect(outerQueue.snapshot()).toEqual({
      globalActive: 0,
      globalWaiting: 0,
      lanes: [],
    });
  });

  test('queue.run rejects with WireClientError (not-sent) on cancel/capacity/maxWaitMs, never calls work, and releases slot when work throws', async () => {
    const queue = createServiceCallQueue({
      maxConcurrent: 1,
      maxWaiting: 1,
      maxWaitMs: 80,
    });
    const gate = Promise.withResolvers<void>();
    let workStarts = 0;

    // 1. Hold slot 1.
    const held = queue.run({ to: 'bravo', service: 'demo.q' }, async () => {
      workStarts += 1;
      await gate.promise;
      return 'held-ok';
    });

    // 2. Cancelled while waiting -> WireClientError('cancelled', 'not-sent'), work never called.
    const abort = new AbortController();
    const cancelledWait = queue.run(
      { to: 'bravo', service: 'demo.q' },
      () => {
        workStarts += 1;
        return 'should-not-run';
      },
      { signal: abort.signal },
    );
    await until(() => queue.snapshot().globalWaiting === 1, 2_000);
    abort.abort();
    let cancelErr: unknown = null;
    try {
      await cancelledWait;
    } catch (err) {
      cancelErr = err;
    }
    expect(cancelErr).toBeInstanceOf(WireClientError);
    expect(cancelErr).toMatchObject({ code: 'cancelled', delivery: 'not-sent' });
    expect(classifyWireFailure(cancelErr)).toMatchObject({
      code: 'cancelled',
      delivery: 'not-dispatched',
      permanence: 'cancelled',
      retry: 'do-not-retry',
    });

    // 3. Fill the single waiting slot, then overflow maxWaiting -> immediate capacity error.
    const waitingForTimeout = queue.run({ to: 'bravo', service: 'demo.q' }, () => {
      workStarts += 1;
      return 'should-not-run';
    });
    let fullErr: unknown = null;
    try {
      await queue.run({ to: 'bravo', service: 'demo.q' }, () => {
        workStarts += 1;
        return 'should-not-run';
      });
    } catch (err) {
      fullErr = err;
    }
    expect(fullErr).toBeInstanceOf(WireClientError);
    expect(fullErr).toMatchObject({ code: 'capacity', delivery: 'not-sent' });
    expect(classifyWireFailure(fullErr)).toMatchObject({
      code: 'capacity',
      delivery: 'not-dispatched',
      permanence: 'transient',
      retry: 'safe',
    });

    // 4. Waiting slot expires after maxWaitMs -> capacity error, work never called.
    let waitTimeoutErr: unknown = null;
    try {
      await waitingForTimeout;
    } catch (err) {
      waitTimeoutErr = err;
    }
    expect(waitTimeoutErr).toBeInstanceOf(WireClientError);
    expect(waitTimeoutErr).toMatchObject({ code: 'capacity', delivery: 'not-sent' });

    gate.resolve();
    expect(await held).toBe('held-ok');
    expect(workStarts).toBe(1);

    // 5. Synchronous throw and async rejection both release the slot cleanly.
    const syncThrow = queue.run({ to: 'bravo', service: 'demo.q' }, () => {
      throw new Error('sync-boom');
    });
    const asyncThrow = queue.run({ to: 'bravo', service: 'demo.q' }, async () => {
      await Bun.sleep(5);
      throw new Error('async-boom');
    });
    const afterThrows = queue.run({ to: 'bravo', service: 'demo.q' }, () => 'recovered');

    await expect(syncThrow).rejects.toThrow('sync-boom');
    await expect(asyncThrow).rejects.toThrow('async-boom');
    expect(await afterThrows).toBe('recovered');
    expect(queue.snapshot()).toEqual({ globalActive: 0, globalWaiting: 0, lanes: [] });
  });

  test('calling wrapped client inside queue.run on the same lane counts slot once; cross-lane never waits while holding a slot; spawned work after run settles obeys limits', async () => {
    const queue = createServiceCallQueue({ maxConcurrent: 1 });
    let activeDuringInner = -1;
    const rawClient: Pick<WireClient, 'invokeService'> = {
      invokeService: async () => {
        activeDuringInner = queue.snapshot().globalActive;
        return makeOk({ n: 42 });
      },
    };
    const wrapped = queue.wrap(rawClient);

    // 1. Same `(to, service)` lane inside `run`: slot counted once, no deadlock.
    const sameLaneResult = await queue.run({ to: 'bravo', service: 'demo.q' }, () =>
      wrapped.invokeService({
        to: 'bravo',
        service: 'demo.q',
        operation: 'read',
        payload: '{}',
        timeoutMs: 1_000,
      }),
    );
    expect(sameLaneResult.outcome.status).toBe('response');
    expect(activeDuringInner).toBe(1);
    expect(queue.snapshot()).toEqual({ globalActive: 0, globalWaiting: 0, lanes: [] });

    // 2. Different `(to, service)` lane inside `run` with no free slot: immediate capacity (not-sent/not-dispatched), never waits.
    const crossInvokeRes = await queue.run({ to: 'bravo', service: 'demo.q' }, () =>
      wrapped.invokeService({
        to: 'charlie',
        service: 'other.svc',
        operation: 'read',
        payload: '{}',
        timeoutMs: 1_000,
      }),
    );
    expect(crossInvokeRes.outcome).toMatchObject({
      status: 'failure',
      code: 'capacity',
      delivery: 'not-dispatched',
    });

    let crossRunErr: unknown = null;
    try {
      await queue.run({ to: 'bravo', service: 'demo.q' }, () =>
        queue.run({ to: 'charlie', service: 'other.svc' }, () => 'never'),
      );
    } catch (err) {
      crossRunErr = err;
    }
    expect(crossRunErr).toBeInstanceOf(WireClientError);
    expect(crossRunErr).toMatchObject({ code: 'capacity', delivery: 'not-sent' });
    expect(queue.snapshot()).toEqual({ globalActive: 0, globalWaiting: 0, lanes: [] });

    // 3. AB/BA cross-lane deadlock without global maxConcurrent: A holds A and calls B, B holds B and calls A -> never hangs; congested call fails immediately with capacity/not-dispatched.
    const perLaneQueue = createServiceCallQueue({ limitOf: () => 1 });
    const rawPerLane: Pick<WireClient, 'invokeService'> = {
      invokeService: async () => makeOk({ n: 1 }),
    };
    const perLaneWrapped = perLaneQueue.wrap(rawPerLane);
    const enteredA = Promise.withResolvers<void>();
    const enteredB = Promise.withResolvers<void>();
    const releaseBoth = Promise.withResolvers<void>();
    const ab = (x: string, y: string, mark: { resolve(): void }) =>
      perLaneQueue.run({ to: x, service: 's' }, async () => {
        mark.resolve();
        await Promise.all([enteredA.promise, enteredB.promise]);
        const res = await perLaneWrapped.invokeService({
          to: y,
          service: 's',
          operation: 'r',
          payload: '{}',
          timeoutMs: 1_000,
        });
        await releaseBoth.promise;
        return res;
      });
    const pA = ab('a', 'b', enteredA);
    const pB = ab('b', 'a', enteredB);
    await Promise.all([enteredA.promise, enteredB.promise]);
    await Bun.sleep(10);
    releaseBoth.resolve();
    const [resA, resB] = await Promise.all([pA, pB]);
    expect(resA.outcome).toMatchObject({
      status: 'failure',
      code: 'capacity',
      delivery: 'not-dispatched',
    });
    expect(resB.outcome).toMatchObject({
      status: 'failure',
      code: 'capacity',
      delivery: 'not-dispatched',
    });
    expect(perLaneQueue.snapshot()).toEqual({
      globalActive: 0,
      globalWaiting: 0,
      lanes: [],
    });

    // 4. Work spawned inside `run` that executes AFTER `run` has settled must NOT bypass limits or falsely fail.
    let now = 0;
    let maxConcurrentSeen = 0;
    const postRunQueue = createServiceCallQueue({ limitOf: () => 1 });
    const rawPostRun: Pick<WireClient, 'invokeService'> = {
      invokeService: async () => {
        now += 1;
        maxConcurrentSeen = Math.max(maxConcurrentSeen, now);
        await Bun.sleep(15);
        now -= 1;
        return makeOk({ n: 1 });
      },
    };
    const postRunWrapped = postRunQueue.wrap(rawPostRun);
    const release = Promise.withResolvers<void>();
    let spawned: Promise<unknown> | undefined;
    await postRunQueue.run({ to: 'a', service: 's' }, async () => {
      spawned = (async () => {
        await release.promise;
        return Promise.all(
          Array.from({ length: 6 }, () =>
            postRunWrapped.invokeService({
              to: 'a',
              service: 's',
              operation: 'r',
              payload: '{}',
              timeoutMs: 1_000,
            }),
          ),
        );
      })();
    });
    release.resolve();
    await spawned;
    expect(maxConcurrentSeen).toBe(1);
    expect(postRunQueue.snapshot()).toEqual({
      globalActive: 0,
      globalWaiting: 0,
      lanes: [],
    });
  });
});

describe('createServiceFetch retryable: false contract with StitchKit createClient', () => {
  test('denied and unsupported reads execute once; offline, capacity and timeout reads retry 3x; writes always execute once', async () => {
    async function runCase(
      op: 'read' | 'write',
      outcomeFactory: () => Awaited<ReturnType<WireClient['invokeService']>>,
    ) {
      let attempts = 0;
      const client = createClient(demoContract, {
        baseUrl: 'http://x.local',
        timeout: 5_000,
        fetch: createServiceFetch(
          {
            invokeService: async () => {
              attempts += 1;
              return outcomeFactory();
            },
            stream() {
              throw new Error('not used');
            },
          },
          { to: 'bravo', descriptor: demoDescriptor, baseUrl: 'http://x.local' },
        ),
      });
      let caught: unknown = null;
      try {
        await client[op]({});
      } catch (err) {
        caught = err;
      }
      const wireErr = extractWireServiceError(caught);
      const retryableDescriptor =
        wireErr === undefined
          ? undefined
          : Object.getOwnPropertyDescriptor(wireErr, 'retryable');
      return { attempts, retryableDescriptor };
    }

    const deniedRead = await runCase('read', () =>
      makeFailure('denied', 'not-dispatched'),
    );
    expect(deniedRead.attempts).toBe(1);
    expect(deniedRead.retryableDescriptor?.value).toBe(false);

    const unsupportedRead = await runCase('read', () =>
      makeFailure('unsupported', 'not-dispatched'),
    );
    expect(unsupportedRead.attempts).toBe(1);
    expect(unsupportedRead.retryableDescriptor?.value).toBe(false);

    const offlineRead = await runCase('read', () =>
      makeFailure('offline', 'not-dispatched'),
    );
    expect(offlineRead.attempts).toBe(3);
    expect(offlineRead.retryableDescriptor).toBeUndefined();

    const capacityRead = await runCase('read', () =>
      makeFailure('capacity', 'not-dispatched'),
    );
    expect(capacityRead.attempts).toBe(3);
    expect(capacityRead.retryableDescriptor).toBeUndefined();

    const timeoutRead = await runCase('read', () => makeFailure('timeout', 'unknown'));
    expect(timeoutRead.attempts).toBe(3);
    expect(timeoutRead.retryableDescriptor).toBeUndefined();

    const offlineWrite = await runCase('write', () =>
      makeFailure('offline', 'not-dispatched'),
    );
    expect(offlineWrite.attempts).toBe(1);
    expect(offlineWrite.retryableDescriptor).toBeUndefined();

    const capacityWrite = await runCase('write', () =>
      makeFailure('capacity', 'not-dispatched'),
    );
    expect(capacityWrite.attempts).toBe(1);
    expect(capacityWrite.retryableDescriptor).toBeUndefined();
  });

  test('stream errors never carry retryable: false so StitchKit followLiveFeed and followServiceStream continue after byte limit and temporary denial', async () => {
    const liveContract = defineContract(
      { prefix: '/demo', scope: 'public' },
      {
        watch: {
          method: 'POST',
          path: '/watch',
          effect: 'read',
          desc: 'Live state feed',
          stream: liveFeedStream({
            state: z.object({ n: z.number() }),
            change: z.object({ n: z.number() }),
          }),
        },
      },
    );
    const liveDescriptor = serviceDescriptorFromContract(liveContract, {
      service: 'demo.live',
      revision: '1',
      maxInflight: 4,
    });

    const encoder = new TextEncoder();
    const frameLine = (item: unknown) =>
      encoder.encode(`${JSON.stringify({ type: 'data', data: item })}\n`);
    const makeSequence = (onOpen: (attempt: number) => void) => {
      let attempt = 0;
      return (): WireFeed<StreamItem> => {
        attempt += 1;
        onOpen(attempt);
        if (attempt === 1) {
          // Attempt 1: yields snapshot 1, then hits byte `limit` (`permanent`).
          return makeStreamFeed([
            {
              kind: 'chunk',
              frame: {
                v: LOCAL_API_VERSION,
                streamId: '00000000-0000-4000-8000-000000000001',
                from: 'bravo',
                seq: 1,
                channel: 'data',
                bytes: 64,
                cursor: null,
                encoding: 'base64',
                data: '',
              },
              data: frameLine({
                kind: 'snapshot',
                epoch: 'e1',
                seq: 1,
                reason: 'opened',
                state: { n: 1 },
              }),
            },
            {
              kind: 'error',
              frame: {
                v: LOCAL_API_VERSION,
                streamId: '00000000-0000-4000-8000-000000000001',
                from: 'bravo',
                failure: 'rejected',
                refusal: 'none',
                reason: 'limit',
                retryAfterMs: null,
                transportCause: null,
                detail: 'stream response byte ceiling reached',
              },
            },
          ]);
        }
        if (attempt === 2) {
          // Attempt 2: temporary `denied` (`not-dispatched`) before grant is restored.
          return makeStreamFeed([
            {
              kind: 'error',
              frame: {
                v: LOCAL_API_VERSION,
                streamId: '00000000-0000-4000-8000-000000000002',
                from: 'bravo',
                failure: 'denied',
                refusal: 'policy',
                reason: 'error',
                delivery: 'not-dispatched',
                retryAfterMs: null,
                transportCause: null,
                detail: 'temporarily denied',
              },
            },
          ]);
        }
        // Attempt 3: recovers with snapshot 2 and stays open until closed.
        let sent = false;
        let closed = false;
        const hold = Promise.withResolvers<void>();
        return {
          close() {
            closed = true;
            hold.resolve();
          },
          async next() {
            if (closed) return { done: true as const, value: undefined };
            if (!sent) {
              sent = true;
              return {
                done: false as const,
                value: {
                  kind: 'chunk' as const,
                  frame: {
                    v: LOCAL_API_VERSION,
                    streamId: '00000000-0000-4000-8000-000000000003',
                    from: 'bravo',
                    seq: 1,
                    channel: 'data' as const,
                    bytes: 64,
                    cursor: null,
                    encoding: 'base64' as const,
                    data: '',
                  },
                  data: frameLine({
                    kind: 'snapshot',
                    epoch: 'e2',
                    seq: 1,
                    reason: 'opened',
                    state: { n: 2 },
                  }),
                },
              };
            }
            await hold.promise;
            return { done: true as const, value: undefined };
          },
          async return() {
            closed = true;
            hold.resolve();
            return { done: true as const, value: undefined };
          },
          [Symbol.asyncIterator]() {
            return this;
          },
        };
      };
    };

    // 1. Real StitchKit `followLiveFeed` over `createClient` + `createServiceFetch`.
    let liveOpens = 0;
    const breaks: Array<{ final: boolean; retryable: unknown }> = [];
    const liveClient = createClient(liveContract, {
      baseUrl: 'http://x.local',
      timeout: 5_000,
      fetch: createServiceFetch(
        {
          invokeService() {
            throw new Error('not used');
          },
          stream: makeSequence((n) => {
            liveOpens = n;
          }),
        },
        { to: 'bravo', descriptor: liveDescriptor, baseUrl: 'http://x.local' },
      ),
    });

    const live = followLiveFeed<{ n: number }, { n: number }>({
      open: () => liveClient.watch(),
      apply: (_state, change) => change,
      retry: { minDelayMs: 10, maxDelayMs: 30, jitter: 0 },
      onBreak: ({ error, final }) => {
        const wireErr = extractWireServiceError(error);
        breaks.push({
          final,
          retryable:
            wireErr === undefined
              ? undefined
              : Object.getOwnPropertyDescriptor(wireErr, 'retryable')?.value,
        });
      },
    });
    try {
      await until(
        () => live.getSnapshot().phase === 'live' && live.getSnapshot().state?.n === 2,
        5_000,
      );
      expect(liveOpens).toBe(3);
      expect(breaks.length).toBeGreaterThanOrEqual(2);
      for (const entry of breaks) {
        expect(entry.final).toBe(false);
        expect(entry.retryable).toBeUndefined();
      }
    } finally {
      live.close();
    }

    // 2. Wire `followServiceStream` with `onPermanentFailure: 'wait'` also continues cleanly.
    let followOpens = 0;
    const followClient = createClient(liveContract, {
      baseUrl: 'http://x.local',
      timeout: 5_000,
      fetch: createServiceFetch(
        {
          invokeService() {
            throw new Error('not used');
          },
          stream: makeSequence((n) => {
            followOpens = n;
          }),
        },
        { to: 'bravo', descriptor: liveDescriptor, baseUrl: 'http://x.local' },
      ),
    });
    const received: number[] = [];
    const feed = followServiceStream(() => followClient.watch(), {
      minPauseMs: 5,
      maxPauseMs: 20,
      onPermanentFailure: 'wait',
    });
    try {
      for await (const ev of feed) {
        if (ev.kind === 'item' && ev.value.kind === 'snapshot') {
          received.push(ev.value.state.n);
          if (ev.value.state.n === 2) break;
        }
      }
    } finally {
      feed.close();
    }
    expect(received).toEqual([1, 2]);
    expect(followOpens).toBe(3);
  });
});
