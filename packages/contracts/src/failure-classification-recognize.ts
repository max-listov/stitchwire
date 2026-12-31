import {
  DEFAULT_MAX_CAUSE_DEPTH,
  RecognizedClientDeliverySchema,
  RecognizedServiceFailureOutcomeSchema,
  type WireClientErrorLike,
  WireCodeTokenSchema,
  type WireServiceErrorLike,
} from './failure-classification-tables.ts';

export function isObjectRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function isErrorObject(value: unknown): value is Error {
  if (typeof value !== 'object' || value === null) return false;
  try {
    return (
      value instanceof Error || Object.prototype.toString.call(value) === '[object Error]'
    );
  } catch {
    return false;
  }
}

export function safeReadProperty(
  target: object,
  key: string,
): { ok: true; value: unknown } | { ok: false } {
  try {
    return { ok: true, value: Reflect.get(target, key) };
  } catch {
    return { ok: false };
  }
}

/**
 * Browser-safe `.cause` walker matching `findCause`: guards against cycles, throwing getters and
 * hostile Proxy traps, walking at most `maxDepth` links (16 by default, outermost node included).
 */
export function walkErrorCause<T>(
  error: unknown,
  match: (node: unknown) => T | undefined,
  maxDepth = DEFAULT_MAX_CAUSE_DEPTH,
): T | undefined {
  if (!Number.isInteger(maxDepth) || maxDepth < 1) {
    throw new RangeError('maxDepth must be a positive integer');
  }
  const seen = new Set<unknown>();
  let current: unknown = error;
  let depth = 0;
  while (current !== undefined && current !== null && depth < maxDepth) {
    if (seen.has(current)) return undefined;
    seen.add(current);
    let matched: T | undefined;
    try {
      matched = match(current);
    } catch {
      return undefined;
    }
    if (matched !== undefined) return matched;
    if (typeof current !== 'object') return undefined;
    const next = safeReadProperty(current, 'cause');
    if (!next.ok) return undefined;
    current = next.value;
    depth += 1;
  }
  return undefined;
}

/**
 * Structural check for `WireServiceError` across duplicate copies and newer minor releases of
 * `@stitchwire/client`. Validates required Wire fields without rejecting additive fields.
 */
export function isWireServiceErrorLike(value: unknown): value is WireServiceErrorLike {
  if (!isErrorObject(value)) return false;
  const name = safeReadProperty(value, 'name');
  if (!name.ok || name.value !== 'WireServiceError') return false;
  const message = safeReadProperty(value, 'message');
  if (!message.ok || typeof message.value !== 'string') return false;
  const traceId = safeReadProperty(value, 'traceId');
  if (!traceId.ok) return false;
  if (traceId.value !== undefined && typeof traceId.value !== 'string') return false;
  const outcome = safeReadProperty(value, 'outcome');
  if (!outcome.ok || !isObjectRecord(outcome.value)) return false;
  let parsed: ReturnType<typeof RecognizedServiceFailureOutcomeSchema.safeParse>;
  try {
    parsed = RecognizedServiceFailureOutcomeSchema.safeParse(outcome.value);
  } catch {
    return false;
  }
  if (!parsed.success) return false;
  const delivery = safeReadProperty(value, 'delivery');
  if (!delivery.ok || delivery.value !== parsed.data.delivery) return false;
  const refusal = safeReadProperty(value, 'refusal');
  if (!refusal.ok || refusal.value !== parsed.data.refusal) return false;
  const detail = safeReadProperty(value, 'detail');
  if (!detail.ok || detail.value !== (parsed.data.detail ?? null)) return false;
  const transportCause = safeReadProperty(value, 'transportCause');
  if (
    !transportCause.ok ||
    transportCause.value !== (parsed.data.transportCause ?? null)
  ) {
    return false;
  }
  const cancellationOrigin = safeReadProperty(value, 'cancellationOrigin');
  if (
    !cancellationOrigin.ok ||
    (cancellationOrigin.value !== undefined &&
      cancellationOrigin.value !== parsed.data.cancellationOrigin)
  ) {
    return false;
  }
  const plannedEnd = safeReadProperty(value, 'plannedEnd');
  if (
    !plannedEnd.ok ||
    (plannedEnd.value !== undefined && typeof plannedEnd.value !== 'boolean')
  ) {
    return false;
  }
  return true;
}

/**
 * Structural check for `WireClientError` across duplicate copies and newer minor releases of
 * `@stitchwire/client`. Validates required Wire fields without rejecting additive metadata fields.
 */
export function isWireClientErrorLike(value: unknown): value is WireClientErrorLike {
  if (!isErrorObject(value)) return false;
  const name = safeReadProperty(value, 'name');
  if (!name.ok || name.value !== 'WireClientError') return false;
  const message = safeReadProperty(value, 'message');
  if (!message.ok || typeof message.value !== 'string') return false;
  const code = safeReadProperty(value, 'code');
  if (!code.ok || !WireCodeTokenSchema.safeParse(code.value).success) return false;
  const delivery = safeReadProperty(value, 'delivery');
  if (!delivery.ok || !RecognizedClientDeliverySchema.safeParse(delivery.value).success)
    return false;
  const metadata = safeReadProperty(value, 'metadata');
  if (!metadata.ok || !isObjectRecord(metadata.value)) return false;
  const status = safeReadProperty(metadata.value, 'status');
  if (!status.ok) return false;
  if (
    status.value !== undefined &&
    (typeof status.value !== 'number' || !Number.isInteger(status.value))
  ) {
    return false;
  }
  const cancellationOrigin = safeReadProperty(metadata.value, 'cancellationOrigin');
  if (!cancellationOrigin.ok) return false;
  if (
    cancellationOrigin.value !== undefined &&
    typeof cancellationOrigin.value !== 'string'
  ) {
    return false;
  }
  return true;
}
