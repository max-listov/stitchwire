import { z } from 'zod';
import { LocalVersionSchema } from '../door/common.ts';
import {
  type Refusal,
  RefusalSchema,
  RetryAfterSchema,
  TRANSPORT_CAUSES,
  type TransportCause,
  TransportCauseSchema,
} from '../protocol/failure.ts';
import { NodeIdSchema } from '../protocol/identity.ts';
import { utf8ByteLength } from '../protocol/payload.ts';
import {
  type ServiceCancellationOrigin,
  ServiceCancellationOriginSchema,
  ServiceDiagnosticsSchema,
} from './diagnostics.ts';
import { SERVICE_MAX_REQUEST_BYTES } from './request-bounds.ts';

export const SERVICE_MAX_RESPONSE_BYTES = 1_048_576;
export const SERVICE_MAX_ENVELOPE_BYTES = 8_388_608;
export const SERVICE_MAX_TIMEOUT_MS = 30_000;
/** Per-node / per-service ceiling on concurrent in-flight service calls across door, lane and executor. */
export const SERVICE_MAX_INFLIGHT = 128;
/**
 * The largest descriptor file a node reads, and the only bound on how many operations a descriptor
 * holds. An operation projected from an owner contract takes a few hundred bytes, so this admits
 * about a thousand of them; a bigger file is a wrong path or a runaway writer, and is refused on
 * every call before more than one byte past this limit is read.
 */
export const SERVICE_MAX_DESCRIPTOR_BYTES = 262_144;

export const ServiceIdSchema = z
  .string()
  .max(128)
  .regex(/^[a-z0-9][a-z0-9._-]*$/);
export const ServiceOperationIdSchema = z
  .string()
  .max(64)
  .regex(/^[a-z0-9][a-z0-9._-]*$/);
export const ServiceRevisionSchema = z
  .string()
  .max(64)
  .regex(/^[a-zA-Z0-9][a-zA-Z0-9._-]*$/);

/** Returns whether `text` parses as one valid JSON document. */
export function isValidJson(text: string): boolean {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

/**
 * UTF-8 byte-bounded payload schema without `JSON.parse`, used on already-validated internal wire
 * hops and agent door output so large JSON payloads are not re-parsed on every hop.
 */
function utf8BoundedText(maxBytes: number) {
  return z
    .string()
    .max(maxBytes)
    .superRefine((text, ctx) => {
      // Every UTF-16 code unit encodes to at most 3 UTF-8 bytes, so shorter strings cannot exceed maxBytes.
      if (text.length * 3 > maxBytes && utf8ByteLength(text) > maxBytes) {
        ctx.addIssue({
          code: 'custom',
          message: `JSON payload exceeds ${maxBytes} UTF-8 bytes`,
        });
      }
    });
}

function jsonText(maxBytes: number) {
  return z
    .string()
    .max(maxBytes)
    .superRefine((text, ctx) => {
      // Every UTF-16 code unit encodes to at most 3 UTF-8 bytes, so shorter strings cannot exceed maxBytes.
      if (text.length * 3 > maxBytes && utf8ByteLength(text) > maxBytes) {
        ctx.addIssue({
          code: 'custom',
          message: `JSON payload exceeds ${maxBytes} UTF-8 bytes`,
        });
        return;
      }
      if (!isValidJson(text)) {
        ctx.addIssue({ code: 'custom', message: 'payload must be one JSON document' });
      }
    });
}
export const ServiceRequestPayloadSchema = jsonText(SERVICE_MAX_REQUEST_BYTES);
export const ServiceResponsePayloadSchema = jsonText(SERVICE_MAX_RESPONSE_BYTES);
export const WireServiceRequestPayloadSchema = utf8BoundedText(SERVICE_MAX_REQUEST_BYTES);
export const WireServiceResponsePayloadSchema = utf8BoundedText(
  SERVICE_MAX_RESPONSE_BYTES,
);

const serviceCallFields = {
  traceId: z.uuid().optional(),
  to: NodeIdSchema,
  service: ServiceIdSchema,
  revision: ServiceRevisionSchema,
  operation: ServiceOperationIdSchema,
  timeoutMs: z.number().int().min(1).max(SERVICE_MAX_TIMEOUT_MS),
};

export const ServiceCallSchema = z.strictObject({
  ...serviceCallFields,
  payload: ServiceRequestPayloadSchema,
});
export type ServiceCall = z.infer<typeof ServiceCallSchema>;

export const ServiceRouteSchema = ServiceCallSchema.extend({
  id: z.uuid(),
  from: NodeIdSchema,
});
export type ServiceRoute = z.infer<typeof ServiceRouteSchema>;

/** Wire-hop counterpart of `ServiceRouteSchema`: enforces shape and UTF-8 byte ceiling without re-parsing JSON. */
export const WireServiceRouteSchema = z.strictObject({
  ...serviceCallFields,
  payload: WireServiceRequestPayloadSchema,
  id: z.uuid(),
  from: NodeIdSchema,
});

// Payload remains a separate string: it cannot overwrite authenticated envelope fields.
// Strict, bounded ASCII metadata plus a byte-bounded payload fit the Unix envelope budget.
export const ServiceIngressSchema = z.strictObject({
  v: z.literal(1),
  id: z.uuid(),
  caller: NodeIdSchema,
  service: ServiceIdSchema,
  revision: ServiceRevisionSchema,
  operation: ServiceOperationIdSchema,
  payload: ServiceRequestPayloadSchema,
});
export type ServiceIngress = z.infer<typeof ServiceIngressSchema>;

export const ServiceFailureCodeSchema = z.enum([
  'denied',
  'unsupported',
  'capacity',
  'invalid-request',
  'offline',
  'timeout',
  'cancelled',
  'unavailable',
  'invalid-response',
]);
export type ServiceFailureCode = z.infer<typeof ServiceFailureCodeSchema>;
export const ServiceFailureOutcomeSchema = z
  .strictObject({
    status: z.literal('failure'),
    code: ServiceFailureCodeSchema,
    delivery: z.enum(['not-dispatched', 'unknown']),
    retryAfterMs: RetryAfterSchema,
    refusal: RefusalSchema,
    detail: z.string().max(4_096).optional(),
    transportCause: TransportCauseSchema.nullable(),
    cancellationOrigin: ServiceCancellationOriginSchema.optional(),
    diagnostics: ServiceDiagnosticsSchema.optional(),
  })
  .superRefine((value, ctx) => {
    const transport =
      value.transportCause === null ? undefined : TRANSPORT_CAUSES[value.transportCause];
    if (transport !== undefined && value.code !== transport.serviceCode)
      ctx.addIssue({
        code: 'custom',
        path: ['code'],
        message: `${value.transportCause} requires code "${transport.serviceCode}"`,
      });
    if (transport !== undefined && value.delivery !== transport.delivery)
      ctx.addIssue({
        code: 'custom',
        path: ['delivery'],
        message: `${value.transportCause} requires delivery "${transport.delivery}"`,
      });
    const refusalCode: Record<
      Exclude<Refusal, 'none'>,
      z.infer<typeof ServiceFailureCodeSchema>
    > = {
      policy: 'denied',
      capacity: 'capacity',
      request: 'invalid-request',
    };
    if (value.refusal !== 'none' && value.code !== refusalCode[value.refusal])
      ctx.addIssue({
        code: 'custom',
        path: ['refusal'],
        message: `${value.refusal} refusal requires code "${refusalCode[value.refusal]}"`,
      });
    if (value.retryAfterMs !== null && value.refusal !== 'capacity')
      ctx.addIssue({
        code: 'custom',
        path: ['retryAfterMs'],
        message: 'retryAfterMs requires capacity refusal',
      });
  });
const serviceResponseFields = {
  status: z.literal('response'),
  delivery: z.literal('received'),
  httpStatus: z
    .number()
    .int()
    .min(200)
    .max(599)
    .refine((code) => code < 300 || code >= 400),
  diagnostics: ServiceDiagnosticsSchema.optional(),
};

export const ServiceOutcomeSchema = z.discriminatedUnion('status', [
  z.strictObject({
    ...serviceResponseFields,
    payload: ServiceResponsePayloadSchema,
  }),
  ServiceFailureOutcomeSchema,
]);
export type ServiceOutcome = z.infer<typeof ServiceOutcomeSchema>;

/** Wire-hop counterpart of `ServiceOutcomeSchema`: enforces shape and UTF-8 byte ceiling without re-parsing JSON. */
export const WireServiceOutcomeSchema = z.discriminatedUnion('status', [
  z.strictObject({
    ...serviceResponseFields,
    payload: WireServiceResponsePayloadSchema,
  }),
  ServiceFailureOutcomeSchema,
]);

// The field bounds imply the envelope ceiling without serializing the document during validation.
export const ServiceResultSchema = z.strictObject({
  id: z.uuid(),
  from: NodeIdSchema,
  outcome: ServiceOutcomeSchema,
});

/** Wire-hop counterpart of `ServiceResultSchema` without redundant `JSON.parse` on internal hops. */
export const WireServiceResultSchema = z.strictObject({
  id: z.uuid(),
  from: NodeIdSchema,
  outcome: WireServiceOutcomeSchema,
});

export const ServiceCancelSchema = z.strictObject({
  id: z.uuid(),
  to: NodeIdSchema,
  origin: ServiceCancellationOriginSchema,
});
export type ServiceResult = z.infer<typeof ServiceResultSchema>;
export const LocalServiceResultSchema = z.strictObject({
  v: LocalVersionSchema,
  outcome: ServiceOutcomeSchema,
  traceId: z.uuid().optional(),
});

/** Agent door output counterpart of `LocalServiceResultSchema`: owner/broker already verified JSON syntax. */
export const LocalServiceWireResultSchema = z.strictObject({
  v: LocalVersionSchema,
  outcome: WireServiceOutcomeSchema,
  traceId: z.uuid().optional(),
});
export function serviceFailure(
  code: z.infer<typeof ServiceFailureCodeSchema>,
  delivery: 'not-dispatched' | 'unknown' = 'not-dispatched',
  transportCause: TransportCause | null = null,
  refusal: Refusal = code === 'capacity'
    ? 'capacity'
    : code === 'denied'
      ? 'policy'
      : code === 'invalid-request'
        ? 'request'
        : 'none',
  detail?: string,
  cancellationOrigin?: ServiceCancellationOrigin,
): ServiceOutcome {
  return ServiceFailureOutcomeSchema.parse({
    status: 'failure',
    code,
    delivery,
    retryAfterMs: null,
    transportCause,
    refusal,
    ...(detail === undefined ? {} : { detail }),
    ...(cancellationOrigin === undefined ? {} : { cancellationOrigin }),
  });
}
