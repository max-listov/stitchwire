import { afterAll, beforeAll, expect, test } from 'bun:test';
import { dirname, join } from 'node:path';
import {
  createServiceFetch,
  createWireClient,
  WireClientError,
  WireServiceError,
} from '../packages/client/src/index.ts';
import {
  SERVICE_TRACE_HEADER,
  type ServiceClientTrace,
} from '../packages/contracts/src/service/diagnostics.ts';
import type { ServiceDescriptor } from '../packages/contracts/src/service/policy-schema.ts';
import { type DoorStand, startDoorStand } from './door-stand.ts';
import { instanceOf } from './narrow.ts';
import { until } from './support.ts';

/**
 * The trace a caller of `createServiceFetch` observes for a unary call, through the client, a door,
 * two agents and a broker: every `start` is closed by a `result`, whether the call was answered,
 * refused before it was sent, or ended by the caller.
 */

const limits = { requestBytes: 1024, responseBytes: 4096, timeoutMs: 20_000 };
const descriptor: ServiceDescriptor = {
  service: 'example.trace',
  revision: '1',
  maxInflight: 4,
  operations: [
    {
      id: 'answer',
      path: '/trace/answer',
      effect: 'read',
      limits,
      response: { kind: 'unary' },
    },
    {
      id: 'hold',
      path: '/trace/hold',
      effect: 'read',
      limits,
      response: { kind: 'unary' },
    },
    {
      id: 'mutate',
      path: '/trace/mutate',
      effect: 'write',
      limits,
      response: { kind: 'unary' },
    },
  ],
};

const traces: ServiceClientTrace[] = [];
const reached: string[] = [];
const holding: { entered: boolean } = { entered: false };
let stand: DoorStand;

beforeAll(async () => {
  stand = await startDoorStand({
    descriptor,
    onTrace: (trace) => traces.push(trace),
    owner: async (request) => {
      const { pathname } = new URL(request.url);
      reached.push(pathname);
      if (pathname === '/trace/hold') {
        holding.entered = true;
        await new Promise<void>((resolve) =>
          request.signal.addEventListener('abort', () => resolve()),
        );
      }
      return new Response('{"answered":true}', {
        headers: { 'content-type': 'application/json' },
      });
    },
  });
});
afterAll(async () => {
  await stand?.stop();
});

const phases = () => traces.map((trace) => trace.phase);

test('an answered call is closed by a result that carries the target phases', async () => {
  traces.length = 0;
  const response = await stand.post('/trace/answer');
  expect(response.status).toBe(200);
  expect(phases()).toEqual(['start', 'result']);
  expect(traces[1]?.diagnostics?.phases.length).toBeGreaterThan(0);
  expect(new Set(traces.map((trace) => trace.traceId)).size).toBe(1);
});

test('a request body that is refused is closed by a result, and nothing reaches the owner', async () => {
  traces.length = 0;
  reached.length = 0;
  const failure = await stand
    .post('/trace/answer', undefined, 'not a JSON document')
    .catch((e: unknown) => e);
  expect(failure).toBeInstanceOf(WireServiceError);
  expect(failure).toMatchObject({
    outcome: { code: 'invalid-request', delivery: 'not-dispatched' },
  });
  expect(phases()).toEqual(['start', 'result']);
  expect(traces[1]?.diagnostics).toBeUndefined();
  expect(traces[0]?.traceId).toBe(traces[1]?.traceId);
  expect(instanceOf(WireServiceError, failure).traceId).toBe(traces[1]?.traceId);
  expect(reached).toEqual([]);
});

test('a call the caller ends while it is open is closed by a result that names who ended it', async () => {
  traces.length = 0;
  holding.entered = false;
  const withdrawal = new AbortController();
  const pending = stand.post('/trace/hold', withdrawal.signal).catch((e: unknown) => e);
  expect(await until(() => holding.entered)).toBe(true);
  expect(phases()).toEqual(['start']);
  withdrawal.abort();
  const failure = await pending;
  expect(failure).toBeInstanceOf(Error);
  expect(await until(() => phases().length === 2)).toBe(true);
  expect(phases()).toEqual(['start', 'result']);
  expect(traces[1]).toMatchObject({
    traceId: traces[0]?.traceId,
    cancellationOrigin: 'caller-abort',
  });
});

test('invokeService closes its start with a result when the client call throws', async () => {
  const own: ServiceClientTrace[] = [];
  using client = createWireClient({
    socketPath: join(dirname(stand.ownerSocket), 'absent.sock'),
  });
  const failure = await client
    .invokeService(
      {
        to: 'absent',
        service: 'example.trace',
        revision: '1',
        operation: 'answer',
        payload: '{}',
        timeoutMs: 1_000,
      },
      { onTrace: (trace) => own.push(trace) },
    )
    .catch((e: unknown) => e);
  expect(failure).toBeInstanceOf(WireClientError);
  expect(failure).toMatchObject({ code: 'unavailable', delivery: 'not-sent' });
  expect(own.map((trace) => trace.phase)).toEqual(['start', 'result']);
  expect(own[0]?.traceId).toBe(own[1]?.traceId);
});

const observerFaults = [
  'sync-start',
  'sync-result',
  'sync-result-once',
  'sync-both',
  'async-start',
  'async-result',
] as const;
type ObserverFault = (typeof observerFaults)[number];

function faultyObserver(fault: ObserverFault): {
  seen: ServiceClientTrace[];
  onTrace: (trace: ServiceClientTrace) => void;
} {
  const seen: ServiceClientTrace[] = [];
  if (fault === 'async-start' || fault === 'async-result') {
    const targetPhase = fault === 'async-start' ? 'start' : 'result';
    return {
      seen,
      onTrace: async (trace) => {
        seen.push(trace);
        if (trace.phase === targetPhase) {
          throw new Error(`observer async failure on ${trace.phase}`);
        }
      },
    };
  }
  let threwOnResult = false;
  return {
    seen,
    onTrace: (trace) => {
      seen.push(trace);
      if (fault === 'sync-result-once' && trace.phase === 'result' && !threwOnResult) {
        threwOnResult = true;
        throw new Error('observer sync failure on first result');
      }
      if (
        (fault === 'sync-start' && trace.phase === 'start') ||
        (fault === 'sync-result' && trace.phase === 'result') ||
        fault === 'sync-both'
      ) {
        throw new Error(`observer sync failure on ${trace.phase}`);
      }
    },
  };
}

async function assertNoUnhandledRejections(run: () => Promise<void>): Promise<void> {
  const unhandled: unknown[] = [];
  const onUnhandled = (reason: unknown) => {
    unhandled.push(reason);
  };
  process.on('unhandledRejection', onUnhandled);
  try {
    await run();
    // Flush one event-loop turn so any unattached async observer rejection surfaces before detaching.
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
  } finally {
    process.off('unhandledRejection', onUnhandled);
  }
  expect(unhandled).toEqual([]);
}

test('throwing or rejecting onTrace preserves confirmed 200 delivery for invokeService and createServiceFetch', async () => {
  await assertNoUnhandledRejections(async () => {
    for (const fault of observerFaults) {
      reached.length = 0;
      const direct = faultyObserver(fault);
      const invoked = await stand.wire.invokeService(
        {
          to: 'worker',
          service: 'example.trace',
          revision: '1',
          operation: 'answer',
          payload: '{}',
          timeoutMs: limits.timeoutMs,
        },
        { onTrace: direct.onTrace },
      );
      expect(invoked.outcome).toMatchObject({
        status: 'response',
        delivery: 'received',
        httpStatus: 200,
        payload: '{"answered":true}',
      });
      expect(reached).toEqual(['/trace/answer']);
      expect(direct.seen.map((trace) => trace.phase)).toEqual(['start', 'result']);
      expect(direct.seen[0]?.traceId).toBe(invoked.traceId);
      expect(direct.seen[1]?.traceId).toBe(invoked.traceId);
      expect(direct.seen[1]?.diagnostics?.phases.length).toBeGreaterThan(0);

      reached.length = 0;
      const fetched = faultyObserver(fault);
      const serviceFetch = createServiceFetch(stand.wire, {
        to: 'worker',
        baseUrl: 'http://owner.invalid',
        descriptor,
        onTrace: fetched.onTrace,
      });
      const response = await serviceFetch('http://owner.invalid/trace/answer', {
        method: 'POST',
        body: '{}',
      });
      expect(response.status).toBe(200);
      expect(await response.text()).toBe('{"answered":true}');
      expect(reached).toEqual(['/trace/answer']);
      expect(fetched.seen.map((trace) => trace.phase)).toEqual(['start', 'result']);
      expect(fetched.seen[0]?.traceId).toBe(fetched.seen[1]?.traceId);
      expect(response.headers.get(SERVICE_TRACE_HEADER)).toBe(
        fetched.seen[0]?.traceId ?? null,
      );
      expect(fetched.seen[1]?.diagnostics?.phases.length).toBeGreaterThan(0);
    }
  });
});

test('throwing or rejecting onTrace preserves service failure verdicts for invokeService and createServiceFetch', async () => {
  await assertNoUnhandledRejections(async () => {
    for (const fault of observerFaults) {
      reached.length = 0;
      const direct = faultyObserver(fault);
      const invoked = await stand.wire.invokeService(
        {
          to: 'worker',
          service: 'example.trace',
          revision: '1',
          operation: 'mutate',
          payload: '{}',
          timeoutMs: limits.timeoutMs,
        },
        { onTrace: direct.onTrace },
      );
      expect(invoked.outcome).toMatchObject({
        status: 'failure',
        code: 'denied',
        delivery: 'not-dispatched',
      });
      expect(reached).toEqual([]);
      expect(direct.seen.map((trace) => trace.phase)).toEqual(['start', 'result']);
      expect(direct.seen[0]?.traceId).toBe(invoked.traceId);
      expect(direct.seen[1]?.traceId).toBe(invoked.traceId);
      expect(direct.seen[1]?.diagnostics?.phases.length).toBeGreaterThan(0);

      reached.length = 0;
      const fetched = faultyObserver(fault);
      const serviceFetch = createServiceFetch(stand.wire, {
        to: 'worker',
        baseUrl: 'http://owner.invalid',
        descriptor,
        onTrace: fetched.onTrace,
      });
      const failure = await serviceFetch('http://owner.invalid/trace/mutate', {
        method: 'POST',
        body: '{}',
      }).catch((e: unknown) => e);
      expect(failure).toBeInstanceOf(WireServiceError);
      expect(failure).toMatchObject({
        outcome: { status: 'failure', code: 'denied', delivery: 'not-dispatched' },
      });
      expect(reached).toEqual([]);
      expect(fetched.seen.map((trace) => trace.phase)).toEqual(['start', 'result']);
      expect(fetched.seen[0]?.traceId).toBe(fetched.seen[1]?.traceId);
      expect(instanceOf(WireServiceError, failure).traceId).toBe(
        fetched.seen[0]?.traceId,
      );
      expect(fetched.seen[1]?.diagnostics?.phases.length).toBeGreaterThan(0);
    }
  });
});

test('throwing or rejecting onTrace preserves WireClientError transport failures for invokeService and createServiceFetch', async () => {
  await assertNoUnhandledRejections(async () => {
    using absent = createWireClient({
      socketPath: join(dirname(stand.ownerSocket), 'absent.sock'),
    });
    for (const fault of observerFaults) {
      const direct = faultyObserver(fault);
      const directFailure = await absent
        .invokeService(
          {
            to: 'worker',
            service: 'example.trace',
            revision: '1',
            operation: 'answer',
            payload: '{}',
            timeoutMs: 1_000,
          },
          { onTrace: direct.onTrace },
        )
        .catch((e: unknown) => e);
      expect(directFailure).toBeInstanceOf(WireClientError);
      expect(directFailure).toMatchObject({ code: 'unavailable', delivery: 'not-sent' });
      expect(direct.seen.map((trace) => trace.phase)).toEqual(['start', 'result']);
      expect(direct.seen[0]?.traceId).toBe(direct.seen[1]?.traceId);
      expect(instanceOf(WireClientError, directFailure).metadata.traceId).toBe(
        direct.seen[0]?.traceId,
      );

      const fetched = faultyObserver(fault);
      const serviceFetch = createServiceFetch(absent, {
        to: 'worker',
        baseUrl: 'http://owner.invalid',
        descriptor,
        onTrace: fetched.onTrace,
      });
      const fetchFailure = await serviceFetch('http://owner.invalid/trace/answer', {
        method: 'POST',
        body: '{}',
      }).catch((e: unknown) => e);
      expect(fetchFailure).toBeInstanceOf(WireClientError);
      expect(fetchFailure).toMatchObject({ code: 'unavailable', delivery: 'not-sent' });
      expect(fetched.seen.map((trace) => trace.phase)).toEqual(['start', 'result']);
      expect(fetched.seen[0]?.traceId).toBe(fetched.seen[1]?.traceId);
    }
  });
});

test('throwing or rejecting onTrace preserves createServiceFetch pre-dispatch body refusal', async () => {
  await assertNoUnhandledRejections(async () => {
    for (const fault of observerFaults) {
      reached.length = 0;
      const fetched = faultyObserver(fault);
      const serviceFetch = createServiceFetch(stand.wire, {
        to: 'worker',
        baseUrl: 'http://owner.invalid',
        descriptor,
        onTrace: fetched.onTrace,
      });
      const failure = await serviceFetch('http://owner.invalid/trace/answer', {
        method: 'POST',
        body: 'not a JSON document',
      }).catch((e: unknown) => e);
      expect(failure).toBeInstanceOf(WireServiceError);
      expect(failure).toMatchObject({
        outcome: {
          status: 'failure',
          code: 'invalid-request',
          delivery: 'not-dispatched',
        },
      });
      expect(reached).toEqual([]);
      expect(fetched.seen.map((trace) => trace.phase)).toEqual(['start', 'result']);
      expect(fetched.seen[0]?.traceId).toBe(fetched.seen[1]?.traceId);
      expect(instanceOf(WireServiceError, failure).traceId).toBe(
        fetched.seen[0]?.traceId,
      );
    }
  });
});
