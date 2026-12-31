import {
  classifyNonErrorValue,
  classifyServiceFailureOutcome,
} from './failure-classification-envelopes.ts';
import {
  isErrorObject,
  isObjectRecord,
  isWireClientErrorLike,
  isWireServiceErrorLike,
  walkErrorCause,
} from './failure-classification-recognize.ts';
import {
  CANCELLATION_ORIGIN_CLASSIFICATION,
  CLIENT_ERROR_CLASSIFICATION,
  computeRetry,
  DEFAULT_MAX_CAUSE_DEPTH,
  isKnownCancellationOrigin,
  isKnownClientErrorCode,
  isKnownStreamEndReason,
  isPermanentServerHttpStatus,
  RecognizedBareServiceFailureOutcomeSchema,
  RecognizedServiceFailureOutcomeSchema,
  RecognizedStreamEndSchema,
  RecognizedStreamErrorSchema,
  SERVICE_FAILURE_CLASSIFICATION,
  STREAM_TERMINAL_REASON_CLASSIFICATION,
  WIRE_FAILURE_CLASSIFICATION,
  type WireClientErrorLike,
  type WireFailureClassification,
  type WireFailureDelivery,
  type WireFailurePermanence,
  type WireFailureRetry,
  type WireFailureSide,
  type WireFailureSource,
  type WireServiceErrorLike,
  type WireServiceFailureOutcomeLike,
} from './failure-classification-tables.ts';
import type { NonCompletedStreamTerminalReason } from './protocol/stream-reason.ts';

export {
  CANCELLATION_ORIGIN_CLASSIFICATION,
  CLIENT_ERROR_CLASSIFICATION,
  isWireClientErrorLike,
  isWireServiceErrorLike,
  SERVICE_FAILURE_CLASSIFICATION,
  STREAM_TERMINAL_REASON_CLASSIFICATION,
  WIRE_FAILURE_CLASSIFICATION,
  type WireClientErrorLike,
  type WireFailureClassification,
  type WireFailureDelivery,
  type WireFailurePermanence,
  type WireFailureRetry,
  type WireFailureSide,
  type WireFailureSource,
  type WireServiceErrorLike,
  type WireServiceFailureOutcomeLike,
  walkErrorCause,
};

function classifyClientErrorLike(error: WireClientErrorLike): WireFailureClassification {
  const delivery: WireFailureDelivery =
    error.delivery === 'not-sent' ? 'not-dispatched' : error.delivery;
  if (!isKnownClientErrorCode(error.code)) {
    // Unknown client code from a newer SDK copy: preserve delivery, never grant `'safe'`.
    return {
      source: 'client',
      code: error.code,
      delivery,
      permanence: 'permanent',
      retry: 'do-not-retry',
      backpressure: false,
      side: 'local-agent',
      retryAfterMs: null,
    };
  }
  if (error.code === 'http') {
    const status = error.metadata.status;
    if (status === 429) {
      return {
        source: 'client',
        code: 'http',
        delivery,
        permanence: 'transient',
        retry: computeRetry('transient', delivery),
        backpressure: true,
        side: 'local-agent',
        retryAfterMs: null,
      };
    }
    if (status !== undefined && status >= 500 && !isPermanentServerHttpStatus(status)) {
      return {
        source: 'client',
        code: 'http',
        delivery,
        permanence: 'transient',
        retry: computeRetry('transient', delivery),
        backpressure: false,
        side: 'local-agent',
        retryAfterMs: null,
      };
    }
    return {
      source: 'client',
      code: 'http',
      delivery,
      permanence: 'permanent',
      retry: 'do-not-retry',
      backpressure: false,
      side: status === 401 || status === 403 ? 'policy' : 'local-agent',
      retryAfterMs: null,
    };
  }
  const base = CLIENT_ERROR_CLASSIFICATION[error.code];
  let side: WireFailureSide = base.side;
  let permanence: WireFailurePermanence = base.permanence;
  if (
    error.code === 'cancelled' &&
    error.metadata.cancellationOrigin !== undefined &&
    isKnownCancellationOrigin(error.metadata.cancellationOrigin)
  ) {
    const originRule =
      CANCELLATION_ORIGIN_CLASSIFICATION[error.metadata.cancellationOrigin];
    side = originRule.side;
    permanence = originRule.permanence;
  }
  return {
    source: 'client',
    code: error.code,
    delivery,
    permanence,
    retry: computeRetry(permanence, delivery),
    backpressure: base.backpressure,
    side,
    retryAfterMs: null,
  };
}

/**
 * Classifies any StitchWire failure — a thrown `WireServiceError` or `WireClientError` (including
 * wrapped `.cause` chains and instances created by a different copy or version of
 * `@stitchwire/client`), a `ServiceOutcome` / `invokeService` result (including owner HTTP 429/5xx
 * answers), a `call()` result, a `stream()` item/frame, a `subscribe()` error frame, or a
 * `publish()` acknowledgement.
 *
 * Returns `undefined` for non-failures (2xx service response, `failure: 'none'`, completed stream)
 * and for unrecognized foreign errors/objects. Never marks a `received` or `unknown`-delivery
 * failure, or an unknown code from a newer SDK copy, as `retry: 'safe'`.
 */
export function classifyWireFailure(
  input: unknown,
  maxDepth = DEFAULT_MAX_CAUSE_DEPTH,
): WireFailureClassification | undefined {
  if (!Number.isInteger(maxDepth) || maxDepth < 1) {
    throw new RangeError('maxDepth must be a positive integer');
  }
  if (input === null || input === undefined || typeof input !== 'object') {
    return undefined;
  }

  // First walk any Error `.cause` chain (outermost Wire error wins).
  const fromChain = walkErrorCause<WireFailureClassification>(
    input,
    (node) => {
      if (isWireServiceErrorLike(node)) {
        const parsed = RecognizedServiceFailureOutcomeSchema.safeParse(node.outcome);
        return parsed.success ? classifyServiceFailureOutcome(parsed.data) : undefined;
      }
      if (isWireClientErrorLike(node)) {
        return classifyClientErrorLike(node);
      }
      return undefined;
    },
    maxDepth,
  );
  if (fromChain !== undefined) return fromChain;

  // Otherwise inspect non-Error Wire envelopes/results safely.
  if (isErrorObject(input) || !isObjectRecord(input)) return undefined;
  try {
    return classifyNonErrorValue(input);
  } catch {
    return undefined;
  }
}

/**
 * Returns the structured non-completed stream terminal reason carried by a `WireServiceError`
 * (including wrapped `.cause` chains and instances created by another copy of `@stitchwire/client`),
 * a bare `ServiceOutcome`, or a `StreamItem`/`StreamEnd`/`StreamError` frame.
 * Never inspects prose `detail` strings.
 */
export function streamEndReasonOf(
  input: unknown,
  maxDepth = DEFAULT_MAX_CAUSE_DEPTH,
): NonCompletedStreamTerminalReason | undefined {
  if (!Number.isInteger(maxDepth) || maxDepth < 1) {
    throw new RangeError('maxDepth must be a positive integer');
  }
  if (input === null || input === undefined || typeof input !== 'object') {
    return undefined;
  }
  const fromChain = walkErrorCause<NonCompletedStreamTerminalReason>(
    input,
    (node) => {
      if (!isWireServiceErrorLike(node)) return undefined;
      const parsed = RecognizedServiceFailureOutcomeSchema.safeParse(node.outcome);
      return parsed.success ? parsed.data.streamEndReason : undefined;
    },
    maxDepth,
  );
  if (fromChain !== undefined) return fromChain;
  if (isErrorObject(input) || !isObjectRecord(input)) return undefined;
  try {
    const candidate =
      (input.kind === 'end' || input.kind === 'error') && isObjectRecord(input.frame)
        ? input.frame
        : 'outcome' in input && isObjectRecord(input.outcome)
          ? input.outcome
          : input;
    const outcome = RecognizedBareServiceFailureOutcomeSchema.safeParse(candidate);
    if (outcome.success) return outcome.data.streamEndReason;
    const end = RecognizedStreamEndSchema.safeParse(candidate);
    if (end.success && isKnownStreamEndReason(end.data.reason)) return end.data.reason;
    const err = RecognizedStreamErrorSchema.safeParse(candidate);
    if (err.success && isKnownStreamEndReason(err.data.reason)) return err.data.reason;
  } catch {
    return undefined;
  }
  return undefined;
}

/**
 * Returns `true` only when `input` carries StitchWire's structured planned-end marker (`plannedEnd:
 * true` on a `WireServiceError`/`ServiceOutcome`, or `planned: true` on a `StreamEnd` frame),
 * across `.cause` chains and multiple copies of `@stitchwire/client`.
 *
 * Older agents (protocol 1) omit `planned`, so `isPlannedStreamEnd` returns `false` without
 * matching English error text; callers fall back to normal transient reconnect backoff.
 */
export function isPlannedStreamEnd(
  input: unknown,
  maxDepth = DEFAULT_MAX_CAUSE_DEPTH,
): boolean {
  if (!Number.isInteger(maxDepth) || maxDepth < 1) {
    throw new RangeError('maxDepth must be a positive integer');
  }
  if (input === null || input === undefined || typeof input !== 'object') {
    return false;
  }
  const fromChain = walkErrorCause<true>(
    input,
    (node) => {
      if (!isWireServiceErrorLike(node)) return undefined;
      const parsed = RecognizedServiceFailureOutcomeSchema.safeParse(node.outcome);
      return parsed.success && parsed.data.plannedEnd === true ? true : undefined;
    },
    maxDepth,
  );
  if (fromChain === true) return true;
  if (isErrorObject(input) || !isObjectRecord(input)) return false;
  try {
    const candidate =
      input.kind === 'end' && isObjectRecord(input.frame)
        ? input.frame
        : 'outcome' in input && isObjectRecord(input.outcome)
          ? input.outcome
          : input;
    const outcome = RecognizedBareServiceFailureOutcomeSchema.safeParse(candidate);
    if (outcome.success) return outcome.data.plannedEnd === true;
    const end = RecognizedStreamEndSchema.safeParse(candidate);
    if (end.success) return end.data.planned === true;
  } catch {
    return false;
  }
  return false;
}
