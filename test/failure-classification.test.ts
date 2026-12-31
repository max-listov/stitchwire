import { describe, expect, test } from 'bun:test';
import {
  CANCELLATION_ORIGIN_CLASSIFICATION,
  CLIENT_ERROR_CLASSIFICATION,
  ClientErrorCodeSchema,
  classifyWireFailure,
  extractWireClientError,
  extractWireServiceError,
  SERVICE_FAILURE_CLASSIFICATION,
  ServiceFailureCodeSchema,
  STREAM_TERMINAL_REASON_CLASSIFICATION,
  WIRE_FAILURE_CLASSIFICATION,
  WireClientError,
  WireServiceError,
  wireErrorCode,
} from '../packages/client/src/index.ts';
import {
  FailureSchema,
  TRANSPORT_CAUSES,
  TransportCauseSchema,
} from '../packages/contracts/src/protocol/failure.ts';
import { StreamTerminalReasonSchema } from '../packages/contracts/src/protocol/stream.ts';
import { ServiceCancellationOriginSchema } from '../packages/contracts/src/service/diagnostics.ts';

describe('classifyWireFailure — exhaustive tables, invariants and forward compatibility', () => {
  test('never returns retry="safe" when delivery is unknown or received across every enum code', () => {
    for (const code of ServiceFailureCodeSchema.options) {
      expect(SERVICE_FAILURE_CLASSIFICATION[code]).toBeDefined();
      for (const delivery of ['unknown', 'received'] as const) {
        const verdict = classifyWireFailure({
          status: 'failure',
          code,
          delivery,
          retryAfterMs: null,
          refusal:
            code === 'capacity'
              ? 'capacity'
              : code === 'denied'
                ? 'policy'
                : code === 'invalid-request'
                  ? 'request'
                  : 'none',
          transportCause: null,
        });
        expect(verdict).toBeDefined();
        expect(verdict?.delivery).toBe(delivery);
        expect(verdict?.retry).not.toBe('safe');
      }
    }

    for (const code of ClientErrorCodeSchema.options) {
      expect(CLIENT_ERROR_CLASSIFICATION[code]).toBeDefined();
      const err = new WireClientError(
        code,
        `client ${code}`,
        'unknown',
        code === 'http' ? { status: 429 } : {},
      );
      const verdict = classifyWireFailure(err);
      expect(verdict).toBeDefined();
      expect(verdict?.source).toBe('client');
      expect(verdict?.delivery).toBe('unknown');
      expect(verdict?.retry).not.toBe('safe');
    }

    for (const failure of FailureSchema.options) {
      if (failure === 'none') continue;
      expect(WIRE_FAILURE_CLASSIFICATION[failure]).toBeDefined();
      const result = {
        id: crypto.randomUUID(),
        from: 'worker',
        code: 1,
        failure,
        refusal: failure === 'denied' ? 'policy' : 'none',
        retryAfterMs: null,
        transportCause: failure === 'transport' ? 'lane-lost-after-dispatch' : null,
        detail: 'x',
        truncated: false,
      };
      const verdict = classifyWireFailure(result);
      expect(verdict).toBeDefined();
      if (verdict?.delivery !== 'not-dispatched') {
        expect(verdict?.retry).not.toBe('safe');
      }
    }

    for (const reason of StreamTerminalReasonSchema.options) {
      const verdict = classifyWireFailure({
        streamId: crypto.randomUUID(),
        lastSeq: 0,
        reason,
      });
      if (reason === 'completed') {
        expect(verdict).toBeUndefined();
      } else {
        expect(STREAM_TERMINAL_REASON_CLASSIFICATION[reason]).toBeDefined();
        expect(verdict).toBeDefined();
        if (verdict?.delivery !== 'not-dispatched') {
          expect(verdict?.retry).not.toBe('safe');
        }
      }
    }
  });

  test('owner HTTP responses (received): 429 and 503 are transient idempotent-only, never safe; 2xx returns undefined', () => {
    expect(
      classifyWireFailure({
        status: 'response',
        delivery: 'received',
        httpStatus: 200,
        payload: '{}',
      }),
    ).toBeUndefined();
    expect(
      classifyWireFailure({
        status: 'response',
        delivery: 'received',
        httpStatus: 204,
        payload: '',
      }),
    ).toBeUndefined();

    const r429 = classifyWireFailure({
      v: 1,
      outcome: {
        status: 'response',
        delivery: 'received',
        httpStatus: 429,
        payload: '{"error":"slow down"}',
      },
    });
    expect(r429).toEqual({
      source: 'service',
      code: 'http-429',
      delivery: 'received',
      permanence: 'transient',
      retry: 'idempotent-only',
      backpressure: true,
      side: 'target',
      retryAfterMs: null,
    });

    const r503 = classifyWireFailure({
      status: 'response',
      delivery: 'received',
      httpStatus: 503,
      payload: '{}',
    });
    expect(r503).toEqual({
      source: 'service',
      code: 'http-503',
      delivery: 'received',
      permanence: 'transient',
      retry: 'idempotent-only',
      backpressure: false,
      side: 'target',
      retryAfterMs: null,
    });

    const r403 = classifyWireFailure({
      status: 'response',
      delivery: 'received',
      httpStatus: 403,
      payload: '{}',
    });
    expect(r403).toEqual({
      source: 'service',
      code: 'http-403',
      delivery: 'received',
      permanence: 'permanent',
      retry: 'do-not-retry',
      backpressure: false,
      side: 'policy',
      retryAfterMs: null,
    });

    // HTTP 501 and 505 are permanent server refusals (never transient / retryable).
    for (const status of [501, 505] as const) {
      expect(
        classifyWireFailure({
          status: 'response',
          delivery: 'received',
          httpStatus: status,
          payload: '{}',
        }),
      ).toEqual({
        source: 'service',
        code: `http-${status}`,
        delivery: 'received',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'target',
        retryAfterMs: null,
      });
      expect(
        classifyWireFailure(
          new WireClientError('http', `HTTP ${status}`, 'not-sent', { status }),
        ),
      ).toEqual({
        source: 'client',
        code: 'http',
        delivery: 'not-dispatched',
        permanence: 'permanent',
        retry: 'do-not-retry',
        backpressure: false,
        side: 'local-agent',
        retryAfterMs: null,
      });
    }

    const r400 = classifyWireFailure({
      status: 'response',
      delivery: 'received',
      httpStatus: 400,
      payload: '{}',
    });
    expect(r400).toEqual({
      source: 'service',
      code: 'http-400',
      delivery: 'received',
      permanence: 'permanent',
      retry: 'do-not-retry',
      backpressure: false,
      side: 'caller',
      retryAfterMs: null,
    });
  });

  test('classifies transport causes, cancellation origins, call(), stream() and event() frames accurately', () => {
    for (const cause of TransportCauseSchema.options) {
      const spec = TRANSPORT_CAUSES[cause];
      const verdict = classifyWireFailure({
        id: crypto.randomUUID(),
        from: 'broker',
        code: -1,
        failure: spec.failure,
        refusal: 'none',
        retryAfterMs: null,
        transportCause: cause,
        detail: cause,
        truncated: false,
      });
      expect(verdict?.source).toBe('call');
      expect(verdict?.delivery).toBe(spec.delivery);
      expect(verdict?.retry).toBe(
        spec.delivery === 'not-dispatched' ? 'safe' : 'idempotent-only',
      );
    }

    // Call with failure: 'none' (even non-zero exit code) is not a Wire failure.
    expect(
      classifyWireFailure({
        id: crypto.randomUUID(),
        from: 'worker',
        code: 2,
        failure: 'none',
        refusal: 'none',
        retryAfterMs: null,
        transportCause: null,
        detail: '',
        truncated: false,
      }),
    ).toBeUndefined();

    // Call exec failure means target received it; permanent and never safe.
    expect(
      classifyWireFailure({
        id: crypto.randomUUID(),
        from: 'worker',
        code: -1,
        failure: 'exec',
        refusal: 'none',
        retryAfterMs: null,
        transportCause: null,
        detail: 'ENOENT',
        truncated: false,
      }),
    ).toEqual({
      source: 'call',
      code: 'exec',
      delivery: 'received',
      permanence: 'permanent',
      retry: 'do-not-retry',
      backpressure: false,
      side: 'target',
      retryAfterMs: null,
    });

    // Mid-flight stream consumer buffer overflow (`rejected` + `capacity` + `reason: 'limit'`) is NOT safe.
    expect(
      classifyWireFailure({
        kind: 'error',
        frame: {
          v: 1,
          streamId: crypto.randomUUID(),
          from: 'worker',
          failure: 'rejected',
          refusal: 'capacity',
          retryAfterMs: null,
          transportCause: null,
          reason: 'limit',
          detail: 'local stream buffer ceiling exceeded',
        },
      }),
    ).toEqual({
      source: 'stream',
      code: 'rejected',
      delivery: 'unknown',
      permanence: 'transient',
      retry: 'idempotent-only',
      backpressure: true,
      side: 'local-agent',
      retryAfterMs: null,
    });

    // Event publish ack: ok=true -> undefined, ok=false capacity -> safe + retryAfterMs.
    expect(
      classifyWireFailure({
        ok: true,
        failure: 'none',
        refusal: 'none',
        retryAfterMs: null,
        transportCause: null,
        detail: '',
      }),
    ).toBeUndefined();
    expect(
      classifyWireFailure({
        ok: false,
        failure: 'denied',
        refusal: 'capacity',
        retryAfterMs: 1200,
        transportCause: null,
        detail: 'topic publish rate reached',
      }),
    ).toEqual({
      source: 'event',
      code: 'denied',
      delivery: 'not-dispatched',
      permanence: 'transient',
      retry: 'safe',
      backpressure: true,
      side: 'target',
      retryAfterMs: 1200,
    });

    // Bare StreamError frames without delivery proof stay delivery="unknown" unless a pre-dispatch
    // transportCause proves the stream never opened.
    const streamId = crypto.randomUUID();
    expect(
      classifyWireFailure({
        streamId,
        from: 'broker',
        failure: 'denied',
        refusal: 'policy',
        retryAfterMs: null,
        transportCause: null,
        reason: 'error',
        detail: 'revoked while open',
      }),
    ).toEqual({
      source: 'stream',
      code: 'denied',
      delivery: 'unknown',
      permanence: 'permanent',
      retry: 'do-not-retry',
      backpressure: false,
      side: 'policy',
      retryAfterMs: null,
    });
    expect(
      classifyWireFailure({
        streamId,
        from: 'broker',
        failure: 'denied',
        refusal: 'capacity',
        retryAfterMs: null,
        transportCause: null,
        reason: 'limit',
        detail: 'busy',
      }),
    ).toEqual({
      source: 'stream',
      code: 'denied',
      delivery: 'unknown',
      permanence: 'transient',
      retry: 'idempotent-only',
      backpressure: true,
      side: 'transport',
      retryAfterMs: null,
    });
    expect(
      classifyWireFailure({
        streamId,
        from: 'broker',
        failure: 'offline',
        refusal: 'none',
        retryAfterMs: null,
        transportCause: null,
        reason: 'disconnect',
        detail: 'offline',
      }),
    ).toEqual({
      source: 'stream',
      code: 'offline',
      delivery: 'unknown',
      permanence: 'transient',
      retry: 'idempotent-only',
      backpressure: false,
      side: 'target',
      retryAfterMs: null,
    });
    expect(
      classifyWireFailure({
        streamId,
        from: 'broker',
        failure: 'offline',
        refusal: 'none',
        retryAfterMs: null,
        transportCause: 'target-offline',
        reason: 'disconnect',
        detail: 'offline',
      }),
    ).toEqual({
      source: 'stream',
      code: 'offline',
      delivery: 'not-dispatched',
      permanence: 'transient',
      retry: 'safe',
      backpressure: false,
      side: 'target',
      retryAfterMs: null,
    });

    // Every cancellation origin follows CANCELLATION_ORIGIN_CLASSIFICATION for both service and client errors.
    for (const origin of ServiceCancellationOriginSchema.options) {
      const rule = CANCELLATION_ORIGIN_CLASSIFICATION[origin];
      const expectedRetry =
        rule.permanence === 'transient' ? 'idempotent-only' : 'do-not-retry';
      const serviceVerdict = classifyWireFailure(
        new WireServiceError({
          status: 'failure',
          code: 'cancelled',
          delivery: 'unknown',
          retryAfterMs: null,
          refusal: 'none',
          transportCause: null,
          cancellationOrigin: origin,
        }),
      );
      expect(serviceVerdict).toEqual({
        source: 'service',
        code: 'cancelled',
        delivery: 'unknown',
        permanence: rule.permanence,
        retry: expectedRetry,
        backpressure: false,
        side: rule.side,
        retryAfterMs: null,
      });

      const clientVerdict = classifyWireFailure(
        new WireClientError('cancelled', `cancelled by ${origin}`, 'unknown', {
          cancellationOrigin: origin,
        }),
      );
      expect(clientVerdict).toEqual({
        source: 'client',
        code: 'cancelled',
        delivery: 'unknown',
        permanence: rule.permanence,
        retry: expectedRetry,
        backpressure: false,
        side: rule.side,
        retryAfterMs: null,
      });
    }

    // Missing or unknown cancellationOrigin stays cautiously cancelled / do-not-retry.
    expect(
      classifyWireFailure(
        new WireServiceError({
          status: 'failure',
          code: 'cancelled',
          delivery: 'unknown',
          retryAfterMs: null,
          refusal: 'none',
          transportCause: null,
        }),
      ),
    ).toMatchObject({
      permanence: 'cancelled',
      retry: 'do-not-retry',
      side: 'caller',
    });
  });

  test('recognizes additive fields and unknown codes from newer SDK copies cautiously (never safe for unknown codes)', () => {
    const withExtraField = Object.assign(new Error('Wire service offline'), {
      name: 'WireServiceError',
      delivery: 'not-dispatched',
      refusal: 'none',
      detail: 'peer offline',
      transportCause: 'target-offline',
      outcome: {
        status: 'failure',
        code: 'offline',
        delivery: 'not-dispatched',
        retryAfterMs: null,
        refusal: 'none',
        transportCause: 'target-offline',
        detail: 'peer offline',
        futureFieldFromNextSdk: { nested: true },
      },
    });
    const extractedExtra = extractWireServiceError(withExtraField);
    expect<unknown>(extractedExtra).toBe(withExtraField);
    expect(extractedExtra?.refusal).toBe('none');
    expect(extractedExtra?.detail).toBe('peer offline');
    expect(extractedExtra?.delivery).toBe('not-dispatched');
    expect(extractedExtra?.transportCause).toBe('target-offline');
    expect(wireErrorCode(withExtraField)).toEqual({ source: 'service', code: 'offline' });
    expect(classifyWireFailure(withExtraField)).toEqual({
      source: 'service',
      code: 'offline',
      delivery: 'not-dispatched',
      permanence: 'transient',
      retry: 'safe',
      backpressure: false,
      side: 'target',
      retryAfterMs: null,
    });

    // Unknown future service code with not-dispatched: recognized, delivery preserved, NEVER safe.
    const futureServiceCode = Object.assign(new Error('Wire service future-quota'), {
      name: 'WireServiceError',
      delivery: 'not-dispatched',
      refusal: 'none',
      detail: null,
      transportCause: null,
      outcome: {
        status: 'failure',
        code: 'future-quota',
        delivery: 'not-dispatched',
        retryAfterMs: null,
        refusal: 'none',
        transportCause: null,
        futureField: 1,
      },
    });
    expect<unknown>(extractWireServiceError(futureServiceCode)).toBe(futureServiceCode);
    expect(wireErrorCode(futureServiceCode)).toEqual({
      source: 'service',
      code: 'future-quota',
    });
    expect(classifyWireFailure(futureServiceCode)).toEqual({
      source: 'service',
      code: 'future-quota',
      delivery: 'not-dispatched',
      permanence: 'permanent',
      retry: 'do-not-retry',
      backpressure: false,
      side: 'target',
      retryAfterMs: null,
    });

    // Unknown future service code with unknown delivery: delivery='unknown', never safe.
    const futureServiceUnknown = Object.assign(new Error('Wire service future-stall'), {
      name: 'WireServiceError',
      delivery: 'unknown',
      refusal: 'capacity',
      detail: null,
      transportCause: null,
      outcome: {
        status: 'failure',
        code: 'future-stall',
        delivery: 'unknown',
        retryAfterMs: 500,
        refusal: 'capacity',
        transportCause: null,
      },
    });
    expect(classifyWireFailure(futureServiceUnknown)).toEqual({
      source: 'service',
      code: 'future-stall',
      delivery: 'unknown',
      permanence: 'transient',
      retry: 'idempotent-only',
      backpressure: true,
      side: 'target',
      retryAfterMs: 500,
    });

    // Unknown future client code with not-sent: recognized, delivery='not-dispatched', NEVER safe.
    const futureClientCode = Object.assign(new Error('future client fail'), {
      name: 'WireClientError',
      code: 'future-client-code',
      delivery: 'not-sent',
      metadata: { futureFlag: true },
    });
    expect<unknown>(extractWireClientError(futureClientCode)).toBe(futureClientCode);
    expect(wireErrorCode(futureClientCode)).toEqual({
      source: 'client',
      code: 'future-client-code',
    });
    expect(classifyWireFailure(futureClientCode)).toEqual({
      source: 'client',
      code: 'future-client-code',
      delivery: 'not-dispatched',
      permanence: 'permanent',
      retry: 'do-not-retry',
      backpressure: false,
      side: 'local-agent',
      retryAfterMs: null,
    });
  });

  test('rejects foreign lookalike objects, hostile proxies and invalid maxDepth', () => {
    const validOutcome = {
      status: 'failure',
      code: 'offline',
      delivery: 'not-dispatched',
      retryAfterMs: null,
      refusal: 'none',
      transportCause: 'target-offline',
    };
    const lookalikes: unknown[] = [
      // Plain object (not an Error) impersonating WireServiceError
      { name: 'WireServiceError', message: 'fake', outcome: validOutcome },
      // Plain object impersonating WireClientError
      {
        name: 'WireClientError',
        message: 'fake',
        code: 'timeout',
        delivery: 'unknown',
        metadata: {},
      },
      // Error with wrong name
      Object.assign(new Error('x'), { name: 'OtherError', outcome: validOutcome }),
      // Error named WireServiceError with incomplete outcome (missing refusal/retryAfterMs/transportCause)
      Object.assign(new Error('x'), {
        name: 'WireServiceError',
        outcome: { status: 'failure', code: 'offline', delivery: 'not-dispatched' },
      }),
      // Error named WireServiceError with valid outcome but missing top-level WireServiceError getters
      Object.assign(new Error('x'), {
        name: 'WireServiceError',
        outcome: validOutcome,
      }),
      // Error named WireClientError missing metadata
      Object.assign(new Error('x'), {
        name: 'WireClientError',
        code: 'timeout',
        delivery: 'unknown',
      }),
      // Error named WireClientError with invalid delivery
      Object.assign(new Error('x'), {
        name: 'WireClientError',
        code: 'timeout',
        delivery: 'maybe',
        metadata: {},
      }),
      // Bare status=failure without delivery
      { status: 'failure', code: 'offline' },
      // Generic Error with code
      Object.assign(new Error('generic'), { code: 'offline' }),
      // Hostile Proxy throwing on every trap
      new Proxy(
        {},
        {
          getPrototypeOf() {
            throw new Error('trap');
          },
          get() {
            throw new Error('trap');
          },
          has() {
            throw new Error('trap');
          },
        },
      ),
    ];

    for (const candidate of lookalikes) {
      expect(extractWireServiceError(candidate)).toBeUndefined();
      expect(extractWireClientError(candidate)).toBeUndefined();
      expect(wireErrorCode(candidate)).toBeUndefined();
      expect(classifyWireFailure(candidate)).toBeUndefined();
    }

    expect(() => classifyWireFailure(new Error('x'), 0)).toThrow(RangeError);
    expect(() => classifyWireFailure(new Error('x'), Number.NaN)).toThrow(RangeError);
  });
});
