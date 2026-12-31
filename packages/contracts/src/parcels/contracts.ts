import { z } from 'zod';
import type { ServiceDescriptor } from '../service/policy-schema.ts';

/**
 * The four wire operations a node makes to a parcel receiver (`stitchwire.parcels`, revision 1):
 * reserve room and signed upload URLs, follow part readiness/expiry/room events, download a ready
 * part over standard file transfer, and release parts once taken.
 */
export const PARCEL_SERVICE = 'stitchwire.parcels';
const PARCEL_REVISION = '1';
export const MAX_PARCEL_PARTS = 256;
/** 16 MiB of a file plus encryption framing overhead. */
export const MAX_PART_BYTES = 16 * 1024 * 1024 + 1024;
const TTL_SECONDS = { min: 60, max: 2 * 86_400 };

const ParcelIdSchema = z.string().regex(/^[A-Za-z0-9_-]{1,128}$/);
const IndexSchema = z.number().int().min(0).max(1_048_575);
const PartStateSchema = z.enum(['waiting', 'ready', 'released']);
const PartSchema = z.strictObject({
  index: IndexSchema,
  bytes: z.number().int().min(1).max(MAX_PART_BYTES),
});
const HeldPartSchema = z.object({ ...PartSchema.shape, state: PartStateSchema });
/**
 * Signed HTTPS `GET` URL for a ready part (secret and opaque, valid as long as the parcel).
 * Downloading parts over direct HTTPS leaves the wire lane free for RPC calls; `parcel.take`
 * remains available as a wire fallback.
 */
const GetUrlSchema = z.url();

export const ParcelReserveInputSchema = z.strictObject({
  parcelId: ParcelIdSchema,
  parts: z
    .array(PartSchema)
    .min(1)
    .max(MAX_PARCEL_PARTS)
    .refine(
      (parts) => new Set(parts.map((part) => part.index)).size === parts.length,
      'a part is named twice',
    ),
  ttlSeconds: z.number().int().min(TTL_SECONDS.min).max(TTL_SECONDS.max),
});
export type ParcelReserveInput = z.infer<typeof ParcelReserveInputSchema>;

export const ParcelReserveOutputSchema = z.discriminatedUnion('status', [
  z.object({
    status: z.literal('reserved'),
    parcelId: ParcelIdSchema,
    expiresAt: z.iso.datetime(),
    /** `putUrl` is present while a part is still awaited. It is a signed secret and opaque. */
    parts: z.array(HeldPartSchema.extend({ putUrl: z.url().nullable() })),
  }),
  /** Nothing is booked. Ask again on the next `room` or `state` item of the feed, never on a timer. */
  z.object({
    status: z.literal('no-room'),
    freeBytes: z.number(),
    limitBytes: z.number(),
  }),
]);
export type ParcelReserveOutput = z.infer<typeof ParcelReserveOutputSchema>;

export const ParcelFollowInputSchema = z.strictObject({});
export const ParcelFollowItemSchema = z.discriminatedUnion('kind', [
  /** Always the first item of a stream: everything held for this node. A parcel absent here is gone. */
  z.object({
    kind: z.literal('state'),
    freeBytes: z.number(),
    parcels: z.array(
      z.object({
        parcelId: ParcelIdSchema,
        expiresAt: z.iso.datetime(),
        parts: z.array(HeldPartSchema.extend({ getUrl: GetUrlSchema.nullable() })),
      }),
    ),
  }),
  z.object({
    kind: z.literal('ready'),
    parcelId: ParcelIdSchema,
    index: IndexSchema,
    bytes: z.number(),
    getUrl: GetUrlSchema,
  }),
  z.object({ kind: z.literal('expired'), parcelId: ParcelIdSchema }),
  z.object({ kind: z.literal('room'), freeBytes: z.number() }),
]);
export type ParcelFollowItem = z.infer<typeof ParcelFollowItemSchema>;

/**
 * Answered as a file stream verified with SHA-256 (`createFileTransferClient(...).downloadFile`).
 * A refused stream surfaces as `unavailable`; the exact state stands in the `parcel.follow` feed.
 */
export const ParcelTakeInputSchema = z.strictObject({
  parcelId: ParcelIdSchema,
  index: IndexSchema,
});

/** Without `indexes`, releases the entire parcel. Repeating or releasing a gone parcel succeeds. */
export const ParcelReleaseInputSchema = z.strictObject({
  parcelId: ParcelIdSchema,
  indexes: z.array(IndexSchema).min(1).max(MAX_PARCEL_PARTS).optional(),
});
export const ParcelReleaseOutputSchema = z.object({ freeBytes: z.number() });

/** The body of a refused unary call: 400 `invalid-request`, 409 `different-parts`, 413 `too-large`. */
export const ParcelRefusalSchema = z.object({
  error: z.enum(['different-parts', 'waiting', 'gone', 'too-large', 'invalid-request']),
  detail: z.string(),
});
export type ParcelRefusal = z.infer<typeof ParcelRefusalSchema>;

const unary = (id: string, requestBytes: number, responseBytes: number) => ({
  id,
  path: `/${id.replace('.', '/')}`,
  effect: 'write' as const,
  limits: { requestBytes, responseBytes, timeoutMs: 10_000 },
  response: { kind: 'unary' as const },
});
const stream = (id: string, responseBytes: number, lifetimeMs: number) => ({
  id,
  path: `/${id.replace('.', '/')}`,
  effect: 'read' as const,
  limits: { requestBytes: 4096, responseBytes, timeoutMs: 10_000 },
  response: { kind: 'stream' as const, lifetimeMs },
});

export const parcelDescriptor: ServiceDescriptor = {
  service: PARCEL_SERVICE,
  revision: PARCEL_REVISION,
  maxInflight: 16,
  operations: [
    unary('parcel.reserve', 65_536, 262_144),
    stream('parcel.follow', 16 * 1024 * 1024, 900_000),
    stream('parcel.take', MAX_PART_BYTES + 65_536, 300_000),
    unary('parcel.release', 65_536, 4096),
  ],
};
