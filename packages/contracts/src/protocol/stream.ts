import { z } from 'zod';
import { DevicePermissionsSchema } from '../device/contracts.ts';
import {
  CallerProcessSchema,
  ServiceHttpStatusSchema,
  ServiceIdSchema,
  ServiceOperationIdSchema,
  ServiceRequestPayloadSchema,
  ServiceRevisionSchema,
} from '../service/contracts.ts';
import {
  MAX_ARG_COUNT,
  MAX_STDIN_BYTES,
  MAX_STREAM_CHUNK_BYTES,
  MAX_STREAM_TIMEOUT_MS,
  MAX_STREAM_TOTAL_BYTES,
  MAX_STREAM_WINDOW_BYTES,
} from './bounds.ts';
import { FailureSchema, RefusalFields, refusalRefinement } from './failure.ts';
import { NodeIdSchema } from './identity.ts';
import { lazySchema } from './lazy-schema.ts';
import {
  addInputBoundIssues,
  BoundedArgSchema,
  base64PayloadRefinement,
  encodeBase64,
} from './payload.ts';
import {
  type StreamTerminalReason,
  StreamTerminalReasonSchema,
} from './stream-reason.ts';

export { type StreamTerminalReason, StreamTerminalReasonSchema };

const StreamIdSchema = lazySchema(() => z.uuid());
export const StreamChannelSchema = lazySchema(() => z.enum(['stdout', 'stderr', 'data']));
export type StreamChannel = z.infer<typeof StreamChannelSchema>;

/** A stream profile a node declares and a caller names. */
export const StreamProfileNameSchema = lazySchema(() =>
  z.string().regex(/^[a-z0-9][a-z0-9:_-]{0,63}$/),
);

const StreamSourceSchema = lazySchema(() =>
  z.discriminatedUnion('kind', [
    z.strictObject({
      kind: z.literal('profile'),
      profile: StreamProfileNameSchema,
      args: z.array(BoundedArgSchema).max(MAX_ARG_COUNT),
      stdin: z.string().max(MAX_STDIN_BYTES).nullable(),
      cursor: z.string().min(1).max(512).nullable(),
    }),
    z.strictObject({
      kind: z.literal('service'),
      service: ServiceIdSchema,
      /** Left out, the stream is opened by the revision that stands; see `ServiceCallSchema`. */
      revision: ServiceRevisionSchema.optional(),
      operation: ServiceOperationIdSchema,
      payload: ServiceRequestPayloadSchema,
    }),
  ]),
);

export const StreamOpenSchema = lazySchema(() =>
  z
    .strictObject({
      streamId: StreamIdSchema,
      ts: z.string().max(64),
      from: NodeIdSchema,
      to: NodeIdSchema,
      source: StreamSourceSchema,
      /** The caller is a device: it opens services only, and is told the owner's status (`StreamHead`). */
      device: z.literal(true).optional(),
      /** Broker-stamped permission set of a restricted device; never accepted from callers. */
      devicePermissions: DevicePermissionsSchema.optional(),
      /** Kernel-observed local process on the calling node, when established by that node's agent. */
      callerProcess: CallerProcessSchema.optional(),
      timeoutMs: z.number().int().min(1).max(MAX_STREAM_TIMEOUT_MS),
      requestedWindowBytes: z.number().int().min(1).max(MAX_STREAM_WINDOW_BYTES),
    })
    .superRefine((open, ctx) => {
      if (open.source.kind !== 'profile') return;
      addInputBoundIssues(ctx, {
        name: 'args',
        values: open.source.args,
        stdin: open.source.stdin,
        path: ['source'],
      });
    }),
);
export type StreamOpen = z.infer<typeof StreamOpenSchema>;

export const StreamLimitsSchema = lazySchema(() =>
  z
    .object({
      maxChunkBytes: z.number().int().min(1).max(MAX_STREAM_CHUNK_BYTES),
      maxWindowBytes: z.number().int().min(1).max(MAX_STREAM_WINDOW_BYTES),
      maxStreamBytes: z.number().int().min(1).max(MAX_STREAM_TOTAL_BYTES),
      slowConsumerTimeoutMs: z.number().int().min(1_000).max(300_000),
    })
    .strict(),
);
export type StreamLimits = z.infer<typeof StreamLimitsSchema>;

export const StreamInvokeSchema = lazySchema(() =>
  z.object({ open: StreamOpenSchema, limits: StreamLimitsSchema }).strict(),
);
export type StreamInvoke = z.infer<typeof StreamInvokeSchema>;

export const StreamAdmissionSchema = lazySchema(() =>
  z
    .object({
      accepted: z.boolean(),
      failure: FailureSchema,
      ...RefusalFields,
      detail: z.string().max(4_096),
      limits: StreamLimitsSchema.nullable(),
    })
    .strict()
    .superRefine(refusalRefinement),
);
export type StreamAdmission = z.infer<typeof StreamAdmissionSchema>;

/**
 * The owner answered: its HTTP status, before the first byte of its body. Sent to a device only.
 *
 * Without it a consumer learns that a feed is open from its first item, which a quiet feed may not
 * send for minutes, and learns nothing of a refusal but that there was one. A status outside 200–299
 * is followed by the body of the refusal and an ordinary end.
 */
export const StreamHeadSchema = lazySchema(() =>
  z.strictObject({
    streamId: StreamIdSchema,
    from: NodeIdSchema,
    status: ServiceHttpStatusSchema,
  }),
);
export type StreamHead = z.infer<typeof StreamHeadSchema>;

const StreamChunkCommonFields = {
  streamId: StreamIdSchema,
  from: NodeIdSchema,
  seq: lazySchema(() => z.number().int().min(0)),
  channel: StreamChannelSchema,
  bytes: lazySchema(() => z.number().int().min(1).max(MAX_STREAM_CHUNK_BYTES)),
  cursor: lazySchema(() => z.string().min(1).max(512).nullable()),
};

/** Local door and wire protocol 1 base64 chunk fields. */
export const StreamChunkFields = {
  ...StreamChunkCommonFields,
  encoding: lazySchema(() => z.literal('base64')),
  data: lazySchema(() => z.string().max(Math.ceil((MAX_STREAM_CHUNK_BYTES * 4) / 3) + 4)),
};

const Base64StreamChunkSchema = lazySchema(() =>
  z.object(StreamChunkFields).strict().superRefine(base64PayloadRefinement),
);
export type Base64StreamChunk = z.infer<typeof Base64StreamChunkSchema>;

/** Wire protocol 2 binary chunk: carries raw bytes without base64 re-encoding across hops. */
const RawStreamChunkSchema = lazySchema(() =>
  z
    .object({
      ...StreamChunkCommonFields,
      encoding: z.literal('raw'),
      data: z.custom<Uint8Array>(
        (value): value is Uint8Array => value instanceof Uint8Array,
      ),
    })
    .strict()
    .superRefine((value, ctx) => {
      if (value.data.byteLength !== value.bytes) {
        ctx.addIssue({
          code: 'custom',
          path: ['bytes'],
          message: 'bytes must match raw data length',
        });
      }
    }),
);

export const StreamChunkSchema = lazySchema(() =>
  z.discriminatedUnion('encoding', [RawStreamChunkSchema, Base64StreamChunkSchema]),
);
export type StreamChunk = z.infer<typeof StreamChunkSchema>;

/** Convert a wire `StreamChunk` to its base64 representation for protocol-1 peers and local JSON doors. */
export function toBase64StreamChunk(chunk: StreamChunk): Base64StreamChunk {
  if (chunk.encoding === 'base64') return chunk;
  return {
    ...chunk,
    encoding: 'base64',
    data: encodeBase64(chunk.data),
  };
}

export const StreamWindowSchema = lazySchema(() =>
  z
    .object({
      streamId: StreamIdSchema,
      from: NodeIdSchema,
      creditBytes: z.number().int().min(1).max(MAX_STREAM_WINDOW_BYTES),
    })
    .strict(),
);
export type StreamWindow = z.infer<typeof StreamWindowSchema>;

export const StreamCancelSchema = lazySchema(() =>
  z
    .object({
      streamId: StreamIdSchema,
      from: NodeIdSchema,
      reason: z.string().min(1).max(512),
    })
    .strict(),
);
export type StreamCancel = z.infer<typeof StreamCancelSchema>;

export const StreamEndFields = {
  streamId: StreamIdSchema,
  from: NodeIdSchema,
  lastSeq: lazySchema(() => z.number().int().min(-1)),
  code: lazySchema(() => z.number().int()),
  reason: StreamTerminalReasonSchema,
  cursor: lazySchema(() => z.string().min(1).max(512).nullable()),
  /**
   * Present (`true`, wire protocol 2+ and local door) when the stream reached its planned
   * post-header lifetime ceiling rather than encountering an opening or idle timeout.
   */
  planned: lazySchema(() => z.literal(true).optional()),
};
export const StreamEndSchema = lazySchema(() => z.object(StreamEndFields).strict());
export type StreamEnd = z.infer<typeof StreamEndSchema>;

export const StreamErrorFields = {
  streamId: StreamIdSchema,
  from: lazySchema(() => z.union([NodeIdSchema, z.literal('broker')])),
  failure: FailureSchema,
  ...RefusalFields,
  /** How the stream ENDED. Orthogonal to `refusal`, which says why it was refused: a stream can
   *  end at `limit` because the producer was over capacity or because the request itself was too
   *  large, and a consumer routes those two differently. */
  reason: StreamTerminalReasonSchema,
  detail: lazySchema(() => z.string().max(4_096)),
  /**
   * Delivery certainty (wire protocol 2+ and local door): `'not-dispatched'` only when refused
   * before opening or before the owner/command ran; `'unknown'` once open, revoked or interrupted.
   */
  delivery: lazySchema(() => z.enum(['not-dispatched', 'unknown']).optional()),
};
export const StreamErrorSchema = lazySchema(() =>
  z.object(StreamErrorFields).strict().superRefine(refusalRefinement),
);
export type StreamError = z.infer<typeof StreamErrorSchema>;

export const StreamAckSchema = lazySchema(() =>
  z.object({ ok: z.boolean(), detail: z.string().max(4_096) }).strict(),
);
export type StreamAck = z.infer<typeof StreamAckSchema>;
