import { z } from 'zod';
import { DevicePermissionsSchema } from '../device/contracts.ts';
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
import { lazySchema } from '../protocol/lazy-schema.ts';
import { utf8ByteLength } from '../protocol/payload.ts';
import { NonCompletedStreamTerminalReasonSchema } from '../protocol/stream-reason.ts';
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

export const ServiceIdSchema = lazySchema(() =>
  z
    .string()
    .max(128)
    .regex(/^[a-z0-9][a-z0-9._-]*$/),
);
export const ServiceOperationIdSchema = lazySchema(() =>
  z
    .string()
    .max(64)
    .regex(/^[a-z0-9][a-z0-9._-]*$/),
);
export const ServiceRevisionSchema = lazySchema(() =>
  z
    .string()
    .max(64)
    .regex(/^[a-zA-Z0-9][a-zA-Z0-9._-]*$/),
);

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
export const ServiceRequestPayloadSchema = lazySchema(() =>
  jsonText(SERVICE_MAX_REQUEST_BYTES),
);
export const WireServiceRequestPayloadSchema = lazySchema(() =>
  utf8BoundedText(SERVICE_MAX_REQUEST_BYTES),
);
export const WireServiceResponsePayloadSchema = lazySchema(() =>
  utf8BoundedText(SERVICE_MAX_RESPONSE_BYTES),
);

function buildServiceCallFields() {
  return {
    traceId: z.uuid().optional(),
    to: NodeIdSchema,
    service: ServiceIdSchema,
    /**
     * The exact contract the caller was built with; another one standing on the target refuses the call.
     * Left out, the call is answered by the revision that stands: for a caller that is updated on its own
     * schedule and reads an answer tolerantly.
     */
    revision: ServiceRevisionSchema.optional(),
    operation: ServiceOperationIdSchema,
    timeoutMs: z.number().int().min(1).max(SERVICE_MAX_TIMEOUT_MS),
  };
}

export const ServiceCallSchema = lazySchema(() =>
  z.strictObject({
    ...buildServiceCallFields(),
    payload: ServiceRequestPayloadSchema,
  }),
);
export type ServiceCall = z.infer<typeof ServiceCallSchema>;

/**
 * Operating-system identity of the local process that opened the calling node's Unix door socket,
 * established by the kernel (`SO_PEERCRED` on Linux, `LOCAL_PEERTOKEN`/`proc_pidpath` on macOS).
 * Never read from caller headers or payloads.
 */
export const CallerProcessSchema = lazySchema(() =>
  z.strictObject({
    pid: z.number().int().min(1).max(4_194_304),
    uid: z.number().int().min(0).max(4_294_967_295),
    /** macOS process-identity generation paired with `pid`; `null` on Linux. */
    pidVersion: z.number().int().min(0).max(4_294_967_295).nullable(),
    executable: z.string().min(1).max(1024).nullable(),
    name: z.string().min(1).max(256).nullable(),
  }),
);
export type CallerProcess = z.infer<typeof CallerProcessSchema>;

export const ServiceRouteSchema = lazySchema(() =>
  ServiceCallSchema.extend({
    device: z.literal(true).optional(),
    /** Broker-stamped permission set of a restricted device; never accepted from callers. */
    devicePermissions: DevicePermissionsSchema.optional(),
    callerProcess: CallerProcessSchema.optional(),
    id: z.uuid(),
    from: NodeIdSchema,
  }),
);
export type ServiceRoute = z.infer<typeof ServiceRouteSchema>;

/** Wire-hop counterpart of `ServiceRouteSchema`: enforces shape and UTF-8 byte ceiling without re-parsing JSON. */
export const WireServiceRouteSchema = lazySchema(() =>
  z.strictObject({
    ...buildServiceCallFields(),
    device: z.literal(true).optional(),
    /** Broker-stamped permission set of a restricted device; never accepted from callers. */
    devicePermissions: DevicePermissionsSchema.optional(),
    callerProcess: CallerProcessSchema.optional(),
    payload: WireServiceRequestPayloadSchema,
    id: z.uuid(),
    from: NodeIdSchema,
  }),
);

// Payload remains a separate string: it cannot overwrite authenticated envelope fields.
// Strict, bounded ASCII metadata plus a byte-bounded payload fit the Unix envelope budget.
export const ServiceIngressSchema = lazySchema(() =>
  z.strictObject({
    v: z.literal(1),
    id: z.uuid(),
    caller: NodeIdSchema,
    /** The caller is a device this node invited, not a node of the fleet. */
    device: z.literal(true).optional(),
    /** Kernel-observed local process on the calling node, when established by that node's agent. */
    callerProcess: CallerProcessSchema.optional(),
    service: ServiceIdSchema,
    revision: ServiceRevisionSchema,
    operation: ServiceOperationIdSchema,
    payload: ServiceRequestPayloadSchema,
  }),
);
export type ServiceIngress = z.infer<typeof ServiceIngressSchema>;

export const ServiceFailureCodeSchema = lazySchema(() =>
  z.enum([
    'denied',
    'unsupported',
    'capacity',
    'invalid-request',
    'offline',
    'timeout',
    'cancelled',
    'unavailable',
    'invalid-response',
  ]),
);
export type ServiceFailureCode = z.infer<typeof ServiceFailureCodeSchema>;
export const ServiceFailureOutcomeSchema = lazySchema(() =>
  z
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
      /**
       * The owner's answer was over the byte limit, so a smaller question may succeed; without it
       * `invalid-response` is a damaged one. Sent to a device only: a node older than this field reads its
       * outcome strictly, and would lose the failure itself.
       */
      exceeded: z.literal('response').optional(),
      /**
       * Structured terminal reason when a service stream ended at a non-completed stream boundary
       * (`timeout`, `limit`, etc.). Set locally by `createServiceFetch`; never sent in unary wire
       * results so protocol-1 nodes parsing unary `service:result` strictly are unaffected.
       */
      streamEndReason: NonCompletedStreamTerminalReasonSchema.optional(),
      /**
       * True when the service stream ended at its planned post-header lifetime ceiling rather than
       * from an opening delay, idle stall or transport failure.
       */
      plannedEnd: z.literal(true).optional(),
    })
    .superRefine((value, ctx) => {
      const transport =
        value.transportCause === null
          ? undefined
          : TRANSPORT_CAUSES[value.transportCause];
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
    }),
);
/** The status of an owner's answer: a redirect is never one. */
export const ServiceHttpStatusSchema = lazySchema(() =>
  z
    .number()
    .int()
    .min(200)
    .max(599)
    .refine((code) => code < 300 || code >= 400),
);
function buildServiceResponseFields() {
  return {
    status: z.literal('response'),
    delivery: z.literal('received'),
    httpStatus: ServiceHttpStatusSchema,
    diagnostics: ServiceDiagnosticsSchema.optional(),
  };
}

/**
 * Whether `payload` is what an answer of this status carries: one JSON document, or nothing at all under
 * a status that says there is no body, which is how an operation without a result answers.
 */
export function isServiceAnswer(httpStatus: number, payload: string): boolean {
  return httpStatus === 204 || httpStatus === 205 ? payload === '' : isValidJson(payload);
}

export const ServiceOutcomeSchema = lazySchema(() =>
  z.discriminatedUnion('status', [
    z
      .strictObject({
        ...buildServiceResponseFields(),
        payload: WireServiceResponsePayloadSchema,
      })
      .superRefine(({ httpStatus, payload }, ctx) => {
        if (!isServiceAnswer(httpStatus, payload))
          ctx.addIssue({
            code: 'custom',
            path: ['payload'],
            message:
              'payload must be one JSON document, or empty under status 204 or 205',
          });
      }),
    ServiceFailureOutcomeSchema,
  ]),
);
export type ServiceOutcome = z.infer<typeof ServiceOutcomeSchema>;

/** Wire-hop counterpart of `ServiceOutcomeSchema`: enforces shape and UTF-8 byte ceiling without re-parsing JSON. */
export const WireServiceOutcomeSchema = lazySchema(() =>
  z.discriminatedUnion('status', [
    z.strictObject({
      ...buildServiceResponseFields(),
      payload: WireServiceResponsePayloadSchema,
    }),
    ServiceFailureOutcomeSchema,
  ]),
);

// The field bounds imply the envelope ceiling without serializing the document during validation.
export const ServiceResultSchema = lazySchema(() =>
  z.strictObject({
    id: z.uuid(),
    from: NodeIdSchema,
    outcome: ServiceOutcomeSchema,
  }),
);

/** Wire-hop counterpart of `ServiceResultSchema` without redundant `JSON.parse` on internal hops. */
export const WireServiceResultSchema = lazySchema(() =>
  z.strictObject({
    id: z.uuid(),
    from: NodeIdSchema,
    outcome: WireServiceOutcomeSchema,
  }),
);

export const ServiceCancelSchema = lazySchema(() =>
  z.strictObject({
    id: z.uuid(),
    to: NodeIdSchema,
    origin: ServiceCancellationOriginSchema,
  }),
);
export type ServiceResult = z.infer<typeof ServiceResultSchema>;
export const LocalServiceResultSchema = lazySchema(() =>
  z.strictObject({
    v: LocalVersionSchema,
    outcome: ServiceOutcomeSchema,
    traceId: z.uuid().optional(),
  }),
);

/** Agent door output counterpart of `LocalServiceResultSchema`: owner/broker already verified JSON syntax. */
export const LocalServiceWireResultSchema = lazySchema(() =>
  z.strictObject({
    v: LocalVersionSchema,
    outcome: WireServiceOutcomeSchema,
    traceId: z.uuid().optional(),
  }),
);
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
