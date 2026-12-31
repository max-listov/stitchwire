import { z } from 'zod';
import { type ClientErrorCode, ClientErrorCodeSchema } from './door/client-error.ts';
import {
  type Failure,
  RetryAfterSchema,
  TRANSPORT_CAUSES,
  type TransportCause,
} from './protocol/failure.ts';
import { lazySchema } from './protocol/lazy-schema.ts';
import {
  type NonCompletedStreamTerminalReason,
  NonCompletedStreamTerminalReasonSchema,
  type StreamTerminalReason,
} from './protocol/stream-reason.ts';
import {
  type ServiceFailureCode,
  ServiceFailureCodeSchema,
  ServiceHttpStatusSchema,
} from './service/contracts.ts';
import {
  type ServiceCancellationOrigin,
  ServiceCancellationOriginSchema,
} from './service/diagnostics.ts';

export type WireFailureDelivery = 'not-dispatched' | 'received' | 'unknown';
export type WireFailurePermanence = 'transient' | 'permanent' | 'cancelled';
export type WireFailureRetry = 'safe' | 'idempotent-only' | 'do-not-retry';
export type WireFailureSide =
  'caller' | 'local-agent' | 'transport' | 'target' | 'policy';
export type WireFailureSource = 'service' | 'client' | 'call' | 'stream' | 'event';

export interface WireFailureClassification {
  readonly source: WireFailureSource;
  readonly code: string;
  readonly delivery: WireFailureDelivery;
  readonly permanence: WireFailurePermanence;
  readonly retry: WireFailureRetry;
  readonly backpressure: boolean;
  readonly side: WireFailureSide;
  readonly retryAfterMs: number | null;
}

export interface WireServiceFailureOutcomeLike {
  readonly status: 'failure';
  readonly code: string;
  readonly delivery: WireFailureDelivery;
  readonly retryAfterMs: number | null;
  readonly refusal: string;
  readonly transportCause: string | null;
  readonly detail?: string;
  readonly cancellationOrigin?: string;
  readonly streamEndReason?: NonCompletedStreamTerminalReason;
  readonly plannedEnd?: true;
}

export interface WireServiceErrorLike extends Error {
  readonly name: 'WireServiceError';
  readonly outcome: WireServiceFailureOutcomeLike;
  readonly traceId?: string;
  readonly delivery: WireFailureDelivery;
  readonly transportCause: string | null;
  readonly refusal: string;
  readonly detail: string | null;
  readonly cancellationOrigin?: string;
  readonly diagnostics?: unknown;
  readonly streamEndReason?: NonCompletedStreamTerminalReason;
  readonly plannedEnd?: boolean;
}

export interface WireClientErrorMetadataLike {
  readonly status?: number;
  readonly actualVersion?: number;
  readonly cause?: unknown;
  readonly traceId?: string;
  readonly cancellationOrigin?: string;
}

export interface WireClientErrorLike extends Error {
  readonly name: 'WireClientError';
  readonly code: string;
  readonly delivery: 'not-sent' | 'not-dispatched' | 'unknown';
  readonly metadata: WireClientErrorMetadataLike;
}

interface FailureRule {
  readonly permanence: WireFailurePermanence;
  readonly backpressure: boolean;
  readonly side: WireFailureSide;
}

interface DeliveryFailureRule extends FailureRule {
  readonly delivery: WireFailureDelivery;
}

interface CancellationOriginRule {
  readonly side: WireFailureSide;
  readonly permanence: 'cancelled' | 'transient';
}

/**
 * Exhaustive classification table for `ServiceFailureCode`.
 * Adding a new service failure code without updating this table fails typecheck.
 */
export const SERVICE_FAILURE_CLASSIFICATION = {
  denied: { permanence: 'permanent', backpressure: false, side: 'policy' },
  unsupported: { permanence: 'permanent', backpressure: false, side: 'target' },
  capacity: { permanence: 'transient', backpressure: true, side: 'target' },
  'invalid-request': { permanence: 'permanent', backpressure: false, side: 'caller' },
  offline: { permanence: 'transient', backpressure: false, side: 'target' },
  timeout: { permanence: 'transient', backpressure: false, side: 'target' },
  cancelled: { permanence: 'cancelled', backpressure: false, side: 'caller' },
  unavailable: { permanence: 'transient', backpressure: false, side: 'target' },
  'invalid-response': { permanence: 'permanent', backpressure: false, side: 'target' },
} as const satisfies Record<ServiceFailureCode, FailureRule>;

/**
 * Exhaustive classification table for `ClientErrorCode`.
 * `http` is refined further from `metadata.status` (429 / 5xx except 501,505 / 401-403).
 * Adding a new client error code without updating this table fails typecheck.
 */
export const CLIENT_ERROR_CLASSIFICATION = {
  'invalid-request': { permanence: 'permanent', backpressure: false, side: 'caller' },
  closed: { permanence: 'permanent', backpressure: false, side: 'caller' },
  capacity: { permanence: 'transient', backpressure: true, side: 'local-agent' },
  cancelled: { permanence: 'cancelled', backpressure: false, side: 'caller' },
  timeout: { permanence: 'transient', backpressure: false, side: 'local-agent' },
  unavailable: { permanence: 'transient', backpressure: false, side: 'local-agent' },
  permission: { permanence: 'permanent', backpressure: false, side: 'policy' },
  transport: { permanence: 'transient', backpressure: false, side: 'local-agent' },
  http: { permanence: 'permanent', backpressure: false, side: 'local-agent' },
  unsupported: { permanence: 'permanent', backpressure: false, side: 'local-agent' },
  version: { permanence: 'permanent', backpressure: false, side: 'local-agent' },
  'invalid-response': {
    permanence: 'permanent',
    backpressure: false,
    side: 'local-agent',
  },
  limit: { permanence: 'permanent', backpressure: false, side: 'caller' },
  'unexpected-eof': {
    permanence: 'transient',
    backpressure: false,
    side: 'local-agent',
  },
} as const satisfies Record<ClientErrorCode, FailureRule>;

/**
 * Exhaustive base classification table for wire `Failure` envelopes (`call`, `stream`, `event`).
 * Refined by `refusal` (`capacity`/`policy`/`request`) and `transportCause` (`TRANSPORT_CAUSES`).
 * Adding a new `Failure` member without updating this table fails typecheck.
 */
export const WIRE_FAILURE_CLASSIFICATION = {
  offline: {
    delivery: 'not-dispatched',
    permanence: 'transient',
    backpressure: false,
    side: 'target',
  },
  denied: {
    delivery: 'not-dispatched',
    permanence: 'permanent',
    backpressure: false,
    side: 'policy',
  },
  timeout: {
    delivery: 'unknown',
    permanence: 'transient',
    backpressure: false,
    side: 'target',
  },
  rejected: {
    delivery: 'not-dispatched',
    permanence: 'permanent',
    backpressure: false,
    side: 'caller',
  },
  exec: {
    delivery: 'received',
    permanence: 'permanent',
    backpressure: false,
    side: 'target',
  },
  transport: {
    delivery: 'unknown',
    permanence: 'transient',
    backpressure: false,
    side: 'transport',
  },
  cancelled: {
    delivery: 'unknown',
    permanence: 'cancelled',
    backpressure: false,
    side: 'caller',
  },
} as const satisfies Record<Exclude<Failure, 'none'>, DeliveryFailureRule>;

/**
 * Exhaustive classification table for non-completed `StreamEnd` terminal reasons.
 * Adding a new `StreamTerminalReason` without updating this table fails typecheck.
 */
export const STREAM_TERMINAL_REASON_CLASSIFICATION = {
  cancelled: {
    delivery: 'unknown',
    permanence: 'cancelled',
    backpressure: false,
    side: 'caller',
  },
  timeout: {
    delivery: 'unknown',
    permanence: 'transient',
    backpressure: false,
    side: 'target',
  },
  limit: {
    delivery: 'unknown',
    permanence: 'permanent',
    backpressure: false,
    side: 'target',
  },
  'slow-consumer': {
    delivery: 'unknown',
    permanence: 'transient',
    backpressure: true,
    side: 'caller',
  },
  disconnect: {
    delivery: 'unknown',
    permanence: 'transient',
    backpressure: false,
    side: 'transport',
  },
  unsupported: {
    delivery: 'not-dispatched',
    permanence: 'permanent',
    backpressure: false,
    side: 'target',
  },
  error: {
    delivery: 'unknown',
    permanence: 'transient',
    backpressure: false,
    side: 'target',
  },
} as const satisfies Record<
  Exclude<StreamTerminalReason, 'completed'>,
  DeliveryFailureRule
>;

/**
 * Exhaustive classification table for observed cancellation origins.
 * Only caller-initiated cancellations (`caller-abort`, `caller-deadline`, `caller-disconnect`,
 * `door-disconnect`) remain `permanence: 'cancelled'`; shutdowns, transport drops and non-caller
 * deadlines are `transient` so idempotent callers can retry across broker/agent restarts.
 */
export const CANCELLATION_ORIGIN_CLASSIFICATION = {
  'caller-abort': { side: 'caller', permanence: 'cancelled' },
  'caller-deadline': { side: 'caller', permanence: 'cancelled' },
  'caller-disconnect': { side: 'caller', permanence: 'cancelled' },
  'door-disconnect': { side: 'caller', permanence: 'cancelled' },
  'door-deadline': { side: 'local-agent', permanence: 'transient' },
  'agent-shutdown': { side: 'local-agent', permanence: 'transient' },
  'broker-deadline': { side: 'transport', permanence: 'transient' },
  'broker-shutdown': { side: 'transport', permanence: 'transient' },
  'lane-disconnect': { side: 'transport', permanence: 'transient' },
  'target-disconnect': { side: 'target', permanence: 'transient' },
  'executor-deadline': { side: 'target', permanence: 'transient' },
} as const satisfies Record<ServiceCancellationOrigin, CancellationOriginRule>;

export const DEFAULT_MAX_CAUSE_DEPTH = 16;

export const WireCodeTokenSchema = lazySchema(() =>
  z
    .string()
    .min(1)
    .max(64)
    .regex(/^[a-z][a-z0-9-]*$/),
);

export const RecognizedServiceFailureOutcomeSchema = lazySchema(() =>
  z.object({
    status: z.literal('failure'),
    code: WireCodeTokenSchema,
    delivery: z.enum(['not-dispatched', 'received', 'unknown']),
    retryAfterMs: RetryAfterSchema,
    refusal: WireCodeTokenSchema,
    transportCause: WireCodeTokenSchema.nullable(),
    detail: z.string().optional(),
    cancellationOrigin: z.string().optional(),
    streamEndReason: NonCompletedStreamTerminalReasonSchema.optional(),
    plannedEnd: z.literal(true).optional(),
  }),
);

export const RecognizedBareServiceFailureOutcomeSchema = lazySchema(() =>
  z.object({
    status: z.literal('failure'),
    code: WireCodeTokenSchema,
    delivery: z.enum(['not-dispatched', 'received', 'unknown']),
    retryAfterMs: RetryAfterSchema.optional().default(null),
    refusal: WireCodeTokenSchema.optional().default('none'),
    transportCause: WireCodeTokenSchema.nullable().optional().default(null),
    detail: z.string().optional(),
    cancellationOrigin: z.string().optional(),
    streamEndReason: NonCompletedStreamTerminalReasonSchema.optional(),
    plannedEnd: z.literal(true).optional(),
  }),
);

export const RecognizedServiceResponseOutcomeSchema = lazySchema(() =>
  z.object({
    status: z.literal('response'),
    delivery: z.literal('received'),
    httpStatus: ServiceHttpStatusSchema,
  }),
);

export const RecognizedClientDeliverySchema = lazySchema(() =>
  z.enum(['not-sent', 'not-dispatched', 'unknown']),
);

export const RecognizedCallResultSchema = lazySchema(() =>
  z.object({
    id: z.uuid(),
    from: z.string().min(1),
    code: z.number().int(),
    failure: WireCodeTokenSchema,
    refusal: WireCodeTokenSchema,
    retryAfterMs: RetryAfterSchema,
    transportCause: WireCodeTokenSchema.nullable(),
    detail: z.string(),
    truncated: z.boolean(),
  }),
);

export const RecognizedStreamErrorSchema = lazySchema(() =>
  z.object({
    streamId: z.uuid(),
    from: z.string().min(1),
    failure: WireCodeTokenSchema,
    refusal: WireCodeTokenSchema,
    retryAfterMs: RetryAfterSchema,
    transportCause: WireCodeTokenSchema.nullable(),
    reason: WireCodeTokenSchema,
    detail: z.string(),
    delivery: z.enum(['not-dispatched', 'unknown']).optional(),
  }),
);

export const RecognizedStreamEndSchema = lazySchema(() =>
  z.object({
    streamId: z.uuid(),
    lastSeq: z.number().int(),
    reason: WireCodeTokenSchema,
    planned: z.literal(true).optional(),
  }),
);

export const RecognizedEventErrorSchema = lazySchema(() =>
  z.object({
    topic: z.string().min(1),
    from: z.literal('broker'),
    failure: WireCodeTokenSchema,
    refusal: WireCodeTokenSchema,
    retryAfterMs: RetryAfterSchema,
    transportCause: WireCodeTokenSchema.nullable(),
    detail: z.string(),
  }),
);

export const RecognizedEventAckSchema = lazySchema(() =>
  z.object({
    ok: z.boolean(),
    failure: WireCodeTokenSchema,
    refusal: WireCodeTokenSchema,
    retryAfterMs: RetryAfterSchema,
    transportCause: WireCodeTokenSchema.nullable(),
    detail: z.string(),
  }),
);

/**
 * Single invariant gate for retryability: `'safe'` is granted ONLY when a failure is transient AND
 * `delivery === 'not-dispatched'`. Received (e.g. owner HTTP 429/503) and unknown-delivery failures
 * are NEVER `'safe'`.
 */
export function computeRetry(
  permanence: WireFailurePermanence,
  delivery: WireFailureDelivery,
): WireFailureRetry {
  if (permanence !== 'transient') return 'do-not-retry';
  return delivery === 'not-dispatched' ? 'safe' : 'idempotent-only';
}

/** HTTP 501 (Not Implemented) and 505 (HTTP Version Not Supported) are permanent server refusals. */
export function isPermanentServerHttpStatus(status: number): boolean {
  return status === 501 || status === 505;
}

export function isKnownServiceFailureCode(code: string): code is ServiceFailureCode {
  return ServiceFailureCodeSchema.safeParse(code).success;
}

export function isKnownClientErrorCode(code: string): code is ClientErrorCode {
  return ClientErrorCodeSchema.safeParse(code).success;
}

export function isKnownWireFailure(code: string): code is Exclude<Failure, 'none'> {
  return Object.hasOwn(WIRE_FAILURE_CLASSIFICATION, code);
}

export function isKnownStreamEndReason(
  reason: string,
): reason is Exclude<StreamTerminalReason, 'completed'> {
  return Object.hasOwn(STREAM_TERMINAL_REASON_CLASSIFICATION, reason);
}

export function isKnownTransportCause(cause: string): cause is TransportCause {
  return Object.hasOwn(TRANSPORT_CAUSES, cause);
}

export function isKnownCancellationOrigin(
  origin: string,
): origin is ServiceCancellationOrigin {
  return ServiceCancellationOriginSchema.safeParse(origin).success;
}
