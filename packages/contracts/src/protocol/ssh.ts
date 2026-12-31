import { z } from 'zod';
import { CallerProcessSchema } from '../service/contracts.ts';
import {
  FailureSchema,
  RefusalFields,
  RefusalSchema,
  refusalRefinement,
} from './failure.ts';
import { NodeIdSchema } from './identity.ts';

/**
 * Protocol v2 narrow SSH byte-stream exception (ADR 0015).
 *
 * The caller names only a target `nodeId`; host, address, port and socket path never cross the
 * wire. Sender identity on every in-session frame (`ssh:data`, `ssh:window`, `ssh:half-close`,
 * `ssh:close`) is bound strictly to the authenticated broker/agent socket, never a frame field.
 */

/** Maximum raw bytes per `ssh:data` frame; matches SSH packet framing without bloating buffers. */
export const SSH_MAX_CHUNK_BYTES = 32 * 1024;
export const SSH_DEFAULT_CHUNK_BYTES = 32 * 1024;

/** Default per-direction credit window (256 KiB); caps broker in-flight memory at <= 512 KiB/session. */
export const SSH_DEFAULT_WINDOW_BYTES = 256 * 1024;
/** Hard ceiling on a single direction's credit window (1 MiB). */
export const SSH_MAX_WINDOW_BYTES = 1024 * 1024;

/** Default and ceiling session lifetime: 24 hours so interactive workdays are not interrupted
 *  while every session still carries a finite ADR 0009 deadline and revokes immediately on policy change. */
export const SSH_DEFAULT_MAX_LIFETIME_MS = 24 * 60 * 60 * 1000;
export const SSH_MAX_LIFETIME_MS = 24 * 60 * 60 * 1000;

/** Default idle ceiling: 1 hour without any `ssh:data` in either direction reclaims abandoned sessions
 *  (active `ssh` clients keep sessions alive via `ServerAliveInterval`). */
export const SSH_DEFAULT_IDLE_TIMEOUT_MS = 60 * 60 * 1000;
export const SSH_MAX_IDLE_TIMEOUT_MS = 24 * 60 * 60 * 1000;

/** Default slow-consumer deadline: 30 seconds at zero credit tears down stalled readers cleanly. */
export const SSH_DEFAULT_SLOW_CONSUMER_TIMEOUT_MS = 30_000;

/** Default concurrency ceilings: 4 concurrent sessions per caller-target pair, 16 per target node,
 *  64 broker-wide. */
export const SSH_DEFAULT_MAX_SESSIONS_PER_PAIR = 4;
export const SSH_DEFAULT_MAX_SESSIONS_PER_TARGET = 16;
export const SSH_DEFAULT_MAX_SESSIONS_TOTAL = 64;

const SshSessionIdSchema = z.uuid();

export const SshCloseReasonSchema = z.enum([
  'completed',
  'disconnect',
  'denied',
  'timeout',
  'idle-timeout',
  'slow-consumer',
  'protocol-error',
  'target-closed',
  'caller-closed',
  'shutdown',
]);
export type SshCloseReason = z.infer<typeof SshCloseReasonSchema>;

export const SshLimitsSchema = z.strictObject({
  chunkBytes: z.number().int().min(1_024).max(SSH_MAX_CHUNK_BYTES),
  windowBytes: z.number().int().min(4_096).max(SSH_MAX_WINDOW_BYTES),
  maxLifetimeMs: z.number().int().min(1_000).max(SSH_MAX_LIFETIME_MS),
  idleTimeoutMs: z.number().int().min(1_000).max(SSH_MAX_IDLE_TIMEOUT_MS),
  slowConsumerTimeoutMs: z.number().int().min(1_000).max(300_000),
});
export type SshLimits = z.infer<typeof SshLimitsSchema>;

export const SshOpenSchema = z.strictObject({
  sessionId: SshSessionIdSchema,
  ts: z.string().max(64),
  from: NodeIdSchema,
  to: NodeIdSchema,
  /** Kernel-observed caller process on the calling node, when established by that node's door. */
  callerProcess: CallerProcessSchema.optional(),
  initialWindowBytes: z.number().int().min(4_096).max(SSH_MAX_WINDOW_BYTES),
  maxLifetimeMs: z.number().int().min(1_000).max(SSH_MAX_LIFETIME_MS).optional(),
});
export type SshOpen = z.infer<typeof SshOpenSchema>;

export const SshAdmissionSchema = z
  .strictObject({
    accepted: z.boolean(),
    failure: FailureSchema,
    ...RefusalFields,
    detail: z.string().max(4_096),
    limits: SshLimitsSchema.nullable(),
    targetInitialWindowBytes: z
      .number()
      .int()
      .min(4_096)
      .max(SSH_MAX_WINDOW_BYTES)
      .nullable(),
  })
  .superRefine(refusalRefinement);
export type SshAdmission = z.infer<typeof SshAdmissionSchema>;

export const SshAcceptSchema = z.strictObject({
  open: SshOpenSchema,
  limits: SshLimitsSchema,
});
export type SshAccept = z.infer<typeof SshAcceptSchema>;

export const SshTargetAckSchema = z
  .strictObject({
    accepted: z.boolean(),
    failure: FailureSchema,
    ...RefusalFields,
    detail: z.string().max(4_096),
    initialWindowBytes: z.number().int().min(4_096).max(SSH_MAX_WINDOW_BYTES).nullable(),
  })
  .superRefine(refusalRefinement);
export type SshTargetAck = z.infer<typeof SshTargetAckSchema>;

/**
 * Bidirectional raw SSH byte chunk. Carried as native MessagePack `Uint8Array` without base64 or
 * zstd compression and without Socket.IO ack so interactive keystrokes travel with minimal latency.
 */
export const SshDataSchema = z
  .strictObject({
    sessionId: SshSessionIdSchema,
    seq: z.number().int().min(0),
    data: z.instanceof(Uint8Array),
    bytes: z.number().int().min(1).max(SSH_MAX_CHUNK_BYTES),
  })
  .superRefine((frame, ctx) => {
    if (frame.data.byteLength !== frame.bytes) {
      ctx.addIssue({
        code: 'custom',
        path: ['bytes'],
        message: 'bytes must match data.byteLength',
      });
    }
  });
export type SshData = z.infer<typeof SshDataSchema>;

export const SshWindowSchema = z.strictObject({
  sessionId: SshSessionIdSchema,
  creditBytes: z.number().int().min(1).max(SSH_MAX_WINDOW_BYTES),
});
export type SshWindow = z.infer<typeof SshWindowSchema>;

/** Half-close (`TCP FIN` equivalent): `lastSeq = -1` when zero `ssh:data` frames were sent. */
export const SshHalfCloseSchema = z.strictObject({
  sessionId: SshSessionIdSchema,
  lastSeq: z.number().int().min(-1),
});
export type SshHalfClose = z.infer<typeof SshHalfCloseSchema>;

export const SshCloseSchema = z.strictObject({
  sessionId: SshSessionIdSchema,
  reason: SshCloseReasonSchema,
  failure: FailureSchema.optional(),
  refusal: RefusalSchema.optional(),
  detail: z.string().max(1_024).optional(),
});
export type SshClose = z.infer<typeof SshCloseSchema>;
