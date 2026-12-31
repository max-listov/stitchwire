import type { z } from 'zod';
import { isObjectRecord, safeReadProperty } from './failure-classification-recognize.ts';
import {
  CANCELLATION_ORIGIN_CLASSIFICATION,
  computeRetry,
  isKnownCancellationOrigin,
  isKnownServiceFailureCode,
  isKnownStreamEndReason,
  isKnownTransportCause,
  isKnownWireFailure,
  isPermanentServerHttpStatus,
  RecognizedBareServiceFailureOutcomeSchema,
  RecognizedCallResultSchema,
  RecognizedEventAckSchema,
  RecognizedEventErrorSchema,
  RecognizedServiceFailureOutcomeSchema,
  RecognizedServiceResponseOutcomeSchema,
  RecognizedStreamEndSchema,
  RecognizedStreamErrorSchema,
  SERVICE_FAILURE_CLASSIFICATION,
  STREAM_TERMINAL_REASON_CLASSIFICATION,
  WIRE_FAILURE_CLASSIFICATION,
  type WireFailureClassification,
  type WireFailureDelivery,
  type WireFailurePermanence,
  type WireFailureSide,
} from './failure-classification-tables.ts';
import { TRANSPORT_CAUSES } from './protocol/failure.ts';

export function classifyServiceFailureOutcome(
  outcome: z.output<typeof RecognizedServiceFailureOutcomeSchema>,
): WireFailureClassification {
  const delivery: WireFailureDelivery = outcome.delivery;
  if (!isKnownServiceFailureCode(outcome.code)) {
    // Unknown code from a newer SDK copy: recognize the error, preserve its delivery certainty,
    // and classify cautiously — NEVER grant `'safe'` to an unknown code.
    const isCapacity = outcome.refusal === 'capacity';
    return {
      source: 'service',
      code: outcome.code,
      delivery,
      permanence: isCapacity ? 'transient' : 'permanent',
      retry: isCapacity ? 'idempotent-only' : 'do-not-retry',
      backpressure: isCapacity,
      side:
        outcome.refusal === 'policy'
          ? 'policy'
          : outcome.refusal === 'request'
            ? 'caller'
            : outcome.transportCause !== null
              ? 'transport'
              : 'target',
      retryAfterMs: outcome.retryAfterMs,
    };
  }
  const base = SERVICE_FAILURE_CLASSIFICATION[outcome.code];
  let side: WireFailureSide = base.side;
  let permanence: WireFailurePermanence = base.permanence;
  if (
    outcome.code === 'cancelled' &&
    outcome.cancellationOrigin !== undefined &&
    isKnownCancellationOrigin(outcome.cancellationOrigin)
  ) {
    const originRule = CANCELLATION_ORIGIN_CLASSIFICATION[outcome.cancellationOrigin];
    side = originRule.side;
    permanence = originRule.permanence;
  } else if (
    (outcome.code === 'timeout' || outcome.code === 'unavailable') &&
    outcome.transportCause !== null
  ) {
    side = 'transport';
  }
  return {
    source: 'service',
    code: outcome.code,
    delivery,
    permanence,
    retry: computeRetry(permanence, delivery),
    backpressure: base.backpressure,
    side,
    retryAfterMs: outcome.retryAfterMs,
  };
}

function classifyServiceResponseOutcome(
  outcome: z.output<typeof RecognizedServiceResponseOutcomeSchema>,
): WireFailureClassification | undefined {
  const { httpStatus } = outcome;
  if (httpStatus >= 200 && httpStatus < 300) return undefined;
  // Owner answered (`delivery: 'received'`): NEVER `'safe'` to retry blindly, including 429 & 503.
  const delivery: WireFailureDelivery = 'received';
  if (httpStatus === 429) {
    return {
      source: 'service',
      code: 'http-429',
      delivery,
      permanence: 'transient',
      retry: computeRetry('transient', delivery),
      backpressure: true,
      side: 'target',
      retryAfterMs: null,
    };
  }
  if (
    httpStatus === 408 ||
    (httpStatus >= 500 && !isPermanentServerHttpStatus(httpStatus))
  ) {
    return {
      source: 'service',
      code: `http-${httpStatus}`,
      delivery,
      permanence: 'transient',
      retry: computeRetry('transient', delivery),
      backpressure: false,
      side: 'target',
      retryAfterMs: null,
    };
  }
  return {
    source: 'service',
    code: `http-${httpStatus}`,
    delivery,
    permanence: 'permanent',
    retry: 'do-not-retry',
    backpressure: false,
    side:
      httpStatus >= 500
        ? 'target'
        : httpStatus === 401 || httpStatus === 403
          ? 'policy'
          : 'caller',
    retryAfterMs: null,
  };
}

/**
 * For a `StreamError` frame, `not-dispatched` is valid ONLY when the local agent/door explicitly
 * certified pre-dispatch refusal (`delivery: 'not-dispatched'`) OR when a pre-dispatch
 * `transportCause` proves the stream never opened. A bare `StreamError` frame without that proof
 * (e.g. mid-stream revocation `denied + policy + error`, or `offline`/`capacity` without proof)
 * MUST stay `'unknown'` so an already-running stream is never reported as `not-dispatched` or `safe`.
 */
function resolveStreamErrorDelivery(envelope: {
  readonly delivery?: 'not-dispatched' | 'unknown';
  readonly transportCause: string | null;
}): WireFailureDelivery {
  if (envelope.delivery === 'not-dispatched') return 'not-dispatched';
  if (envelope.delivery === 'unknown') return 'unknown';
  if (
    envelope.transportCause !== null &&
    isKnownTransportCause(envelope.transportCause) &&
    TRANSPORT_CAUSES[envelope.transportCause].delivery === 'not-dispatched'
  ) {
    return 'not-dispatched';
  }
  return 'unknown';
}

function classifyWireEnvelope(
  source: 'call' | 'stream' | 'event',
  envelope: {
    readonly failure: string;
    readonly refusal: string;
    readonly retryAfterMs: number | null;
    readonly transportCause: string | null;
    readonly from?: string;
    readonly reason?: string;
    readonly delivery?: 'not-dispatched' | 'unknown';
  },
): WireFailureClassification | undefined {
  if (envelope.failure === 'none') return undefined;
  const { refusal } = envelope;

  // Mid-flight stream byte/chunk limit (not capacity): producer already ran.
  if (source === 'stream' && envelope.reason === 'limit' && refusal !== 'capacity') {
    return {
      source,
      code: envelope.failure,
      delivery: 'unknown',
      permanence: 'permanent',
      retry: 'do-not-retry',
      backpressure: false,
      side: 'target',
      retryAfterMs: null,
    };
  }

  // Mid-flight slow consumer refusal on a stream.
  if (source === 'stream' && envelope.reason === 'slow-consumer') {
    return {
      source,
      code: envelope.failure,
      delivery: 'unknown',
      permanence: 'transient',
      retry: 'idempotent-only',
      backpressure: true,
      side: 'caller',
      retryAfterMs: envelope.retryAfterMs,
    };
  }

  if (!isKnownWireFailure(envelope.failure)) {
    const isCapacity = refusal === 'capacity';
    return {
      source,
      code: envelope.failure,
      delivery: 'unknown',
      permanence: isCapacity ? 'transient' : 'permanent',
      retry: isCapacity ? 'idempotent-only' : 'do-not-retry',
      backpressure: isCapacity,
      side:
        refusal === 'policy' ? 'policy' : refusal === 'request' ? 'caller' : 'transport',
      retryAfterMs: envelope.retryAfterMs,
    };
  }

  const base = WIRE_FAILURE_CLASSIFICATION[envelope.failure];
  let delivery: WireFailureDelivery =
    source === 'stream' ? resolveStreamErrorDelivery(envelope) : base.delivery;
  let permanence: WireFailurePermanence = base.permanence;
  let backpressure: boolean = base.backpressure;
  let side: WireFailureSide = base.side;

  if (envelope.failure === 'transport') {
    if (
      envelope.transportCause !== null &&
      isKnownTransportCause(envelope.transportCause)
    ) {
      delivery =
        source === 'stream'
          ? resolveStreamErrorDelivery(envelope)
          : TRANSPORT_CAUSES[envelope.transportCause].delivery;
    } else {
      delivery = 'unknown';
    }
  } else if (envelope.failure === 'timeout') {
    if (envelope.transportCause === 'acknowledgement-timeout') {
      side = 'transport';
    }
  } else if (envelope.failure === 'denied') {
    if (refusal === 'capacity') {
      permanence = 'transient';
      backpressure = true;
      side = envelope.from === 'broker' ? 'transport' : 'target';
    } else if (refusal === 'request') {
      side = 'caller';
    } else {
      side = 'policy';
    }
  } else if (envelope.failure === 'rejected') {
    // Mid-flight local consumer stream buffer overflow (`rejected` + `limit`): work already started.
    if (source === 'stream' && envelope.reason === 'limit') {
      delivery = 'unknown';
    }
    if (refusal === 'capacity') {
      permanence = 'transient';
      backpressure = true;
      side =
        source === 'stream' && envelope.reason === 'limit'
          ? 'local-agent'
          : envelope.from === 'broker'
            ? 'transport'
            : 'target';
    } else if (refusal === 'policy') {
      side = 'policy';
    }
  }

  return {
    source,
    code: envelope.failure,
    delivery,
    permanence,
    retry: computeRetry(permanence, delivery),
    backpressure,
    side,
    retryAfterMs: envelope.retryAfterMs,
  };
}

function classifyStreamEnd(
  frame: z.output<typeof RecognizedStreamEndSchema>,
): WireFailureClassification | undefined {
  if (frame.reason === 'completed') return undefined;
  if (!isKnownStreamEndReason(frame.reason)) {
    return {
      source: 'stream',
      code: frame.reason,
      delivery: 'unknown',
      permanence: 'permanent',
      retry: 'do-not-retry',
      backpressure: false,
      side: 'target',
      retryAfterMs: null,
    };
  }
  const base = STREAM_TERMINAL_REASON_CLASSIFICATION[frame.reason];
  return {
    source: 'stream',
    code: frame.reason,
    delivery: base.delivery,
    permanence: base.permanence,
    retry: computeRetry(base.permanence, base.delivery),
    backpressure: base.backpressure,
    side: base.side,
    retryAfterMs: null,
  };
}

export function classifyNonErrorValue(
  value: Record<string, unknown>,
): WireFailureClassification | undefined {
  // 1. Wrapped `StreamItem` / `EventItem` (`{ kind, frame }`).
  const kind = safeReadProperty(value, 'kind');
  if (kind.ok && typeof kind.value === 'string') {
    if (
      kind.value === 'chunk' ||
      kind.value === 'event' ||
      kind.value === 'subscription' ||
      kind.value === 'gap'
    ) {
      return undefined;
    }
    const frame = safeReadProperty(value, 'frame');
    if (frame.ok && isObjectRecord(frame.value)) {
      if (kind.value === 'end') {
        const parsed = RecognizedStreamEndSchema.safeParse(frame.value);
        if (parsed.success) return classifyStreamEnd(parsed.data);
      } else if (kind.value === 'error') {
        const streamErr = RecognizedStreamErrorSchema.safeParse(frame.value);
        if (streamErr.success) return classifyWireEnvelope('stream', streamErr.data);
        const eventErr = RecognizedEventErrorSchema.safeParse(frame.value);
        if (eventErr.success) return classifyWireEnvelope('event', eventErr.data);
      }
    }
  }

  // 2. `LocalServiceResult` (`{ v, outcome }`) wrapper from `client.invokeService()`.
  const versionProp = safeReadProperty(value, 'v');
  const outcomeProp = safeReadProperty(value, 'outcome');
  if (
    versionProp.ok &&
    typeof versionProp.value === 'number' &&
    Number.isInteger(versionProp.value) &&
    versionProp.value >= 1 &&
    outcomeProp.ok &&
    isObjectRecord(outcomeProp.value)
  ) {
    const failureOutcome = RecognizedServiceFailureOutcomeSchema.safeParse(
      outcomeProp.value,
    );
    if (failureOutcome.success) return classifyServiceFailureOutcome(failureOutcome.data);
    const responseOutcome = RecognizedServiceResponseOutcomeSchema.safeParse(
      outcomeProp.value,
    );
    if (responseOutcome.success)
      return classifyServiceResponseOutcome(responseOutcome.data);
  }

  // 3. Bare `ServiceOutcome` (`status: 'failure' | 'response'`).
  const statusProp = safeReadProperty(value, 'status');
  if (statusProp.ok && statusProp.value === 'failure') {
    const parsed = RecognizedBareServiceFailureOutcomeSchema.safeParse(value);
    if (parsed.success) return classifyServiceFailureOutcome(parsed.data);
  }
  if (statusProp.ok && statusProp.value === 'response') {
    const parsed = RecognizedServiceResponseOutcomeSchema.safeParse(value);
    if (parsed.success) return classifyServiceResponseOutcome(parsed.data);
  }

  // 4. Raw `StreamError` / `StreamEnd` frames.
  const streamErr = RecognizedStreamErrorSchema.safeParse(value);
  if (streamErr.success) return classifyWireEnvelope('stream', streamErr.data);
  const streamEnd = RecognizedStreamEndSchema.safeParse(value);
  if (streamEnd.success) return classifyStreamEnd(streamEnd.data);

  // 5. Raw `CallResult` / `LocalResult` from `client.call()`.
  const callResult = RecognizedCallResultSchema.safeParse(value);
  if (callResult.success) return classifyWireEnvelope('call', callResult.data);

  // 6. Raw `EventError` and `PublishResult` / `EventAck`.
  const eventErr = RecognizedEventErrorSchema.safeParse(value);
  if (eventErr.success) return classifyWireEnvelope('event', eventErr.data);
  const eventAck = RecognizedEventAckSchema.safeParse(value);
  if (eventAck.success) {
    if (eventAck.data.ok || eventAck.data.failure === 'none') return undefined;
    return classifyWireEnvelope('event', eventAck.data);
  }

  return undefined;
}
