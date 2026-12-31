import { z } from 'zod';
import { MAX_STREAM_TIMEOUT_MS, MAX_STREAM_TOTAL_BYTES } from '../protocol/bounds.ts';
import { lazySchema } from '../protocol/lazy-schema.ts';
import { SERVICE_MAX_TIMEOUT_MS } from './contracts.ts';
import type { ServiceOperationSchema } from './policy-schema.ts';
import { SERVICE_MAX_REQUEST_BYTES } from './request-bounds.ts';

/** Four-byte magic prefix of every StitchWire framed file-transfer download stream. */
export const FILE_TRANSFER_MAGIC = new Uint8Array([0x53, 0x57, 0x46, 0x54]); // "SWFT"
export const FILE_TRANSFER_VERSION = 1;
/**
 * Optional response header emitted by `createFileStreamResponse` declaring the minimum framed
 * stream byte count so the producer agent can refuse streams exceeding the broker/service ceiling
 * before reading or transmitting file data.
 */
export const FILE_STREAM_BYTES_HEADER = 'x-stitchwire-stream-bytes';
const FRAME_DATA = 0x01;
const FRAME_TRAILER = 0x02;
const MAX_HEADER_BYTES = 64 * 1024;
const MAX_TRAILER_BYTES = 4 * 1024;
const MAX_DATA_FRAME_BYTES = 1024 * 1024;

/** Default raw bytes per upload part; base64 + JSON envelope comfortably stays inside 1 MiB. */
export const FILE_TRANSFER_DEFAULT_CHUNK_BYTES = 512 * 1024;
/** Maximum raw bytes per upload part that still fits inside `SERVICE_MAX_REQUEST_BYTES` after base64 + JSON. */
export const FILE_TRANSFER_MAX_CHUNK_BYTES = 700 * 1024;
/** Default inactivity timeout before an uncommitted upload spool directory is swept. */
export const FILE_TRANSFER_DEFAULT_STALE_MS = 10 * 60_000;

export const Sha256HexSchema = lazySchema(() => z.string().regex(/^[0-9a-f]{64}$/));
/** Matches `createChunkSpool`'s upload id grammar (`1–128` of `[A-Za-z0-9_-]`). */
export const FileUploadIdSchema = lazySchema(() =>
  z.string().regex(/^[A-Za-z0-9_-]{1,128}$/),
);

export const FileTransferHeaderSchema = lazySchema(() =>
  z.strictObject({
    size: z.number().int().min(0).max(MAX_STREAM_TOTAL_BYTES).optional(),
    contentType: z.string().min(1).max(256).optional(),
    filename: z.string().min(1).max(512).optional(),
    metadata: z.record(z.string(), z.unknown()).optional(),
  }),
);
export type FileTransferHeader = z.infer<typeof FileTransferHeaderSchema>;

export const FileTransferTrailerSchema = lazySchema(() =>
  z.strictObject({
    bytes: z.number().int().min(0).max(MAX_STREAM_TOTAL_BYTES),
    sha256: Sha256HexSchema,
  }),
);
export type FileTransferTrailer = z.infer<typeof FileTransferTrailerSchema>;

export const FileUploadFinalizeOutputSchema = lazySchema(() =>
  z.strictObject({
    uploadId: FileUploadIdSchema,
    bytes: z.number().int().min(0).max(MAX_STREAM_TOTAL_BYTES),
    sha256: Sha256HexSchema,
    result: z.unknown().optional(),
  }),
);
export type FileUploadFinalizeOutput = z.infer<typeof FileUploadFinalizeOutputSchema>;

export const FileUploadInitInputSchema = lazySchema(() =>
  z.strictObject({
    uploadId: FileUploadIdSchema,
    totalBytes: z.number().int().min(0).max(MAX_STREAM_TOTAL_BYTES),
    chunkBytes: z.number().int().min(1024).max(FILE_TRANSFER_MAX_CHUNK_BYTES),
    chunkCount: z.number().int().min(0).max(1_048_576),
    contentType: z.string().min(1).max(256).optional(),
    filename: z.string().min(1).max(512).optional(),
    metadata: z.record(z.string(), z.unknown()).optional(),
  }),
);
export type FileUploadInitInput = z.infer<typeof FileUploadInitInputSchema>;

export const FileUploadInitOutputSchema = lazySchema(() =>
  z.discriminatedUnion('status', [
    z.strictObject({ status: z.literal('opened') }),
    z.strictObject({ status: z.literal('reopened') }),
    z.strictObject({
      status: z.literal('finished'),
      finished: FileUploadFinalizeOutputSchema,
    }),
  ]),
);
export type FileUploadInitOutput = z.infer<typeof FileUploadInitOutputSchema>;

export const FileUploadPartInputSchema = lazySchema(() =>
  z.strictObject({
    uploadId: FileUploadIdSchema,
    index: z.number().int().min(0).max(1_048_575),
    bytes: z.number().int().min(1).max(FILE_TRANSFER_MAX_CHUNK_BYTES),
    sha256: Sha256HexSchema,
    data: z
      .string()
      .min(4)
      .max(Math.ceil((FILE_TRANSFER_MAX_CHUNK_BYTES * 4) / 3) + 4),
  }),
);
export type FileUploadPartInput = z.infer<typeof FileUploadPartInputSchema>;

export const FileUploadPartOutputSchema = lazySchema(() =>
  z.strictObject({
    status: z.enum(['stored', 'repeated']),
  }),
);
export type FileUploadPartOutput = z.infer<typeof FileUploadPartOutputSchema>;

export const FileUploadFinalizeInputSchema = lazySchema(() =>
  z.strictObject({
    uploadId: FileUploadIdSchema,
    sha256: Sha256HexSchema,
  }),
);
export type FileUploadFinalizeInput = z.infer<typeof FileUploadFinalizeInputSchema>;

export interface FileTransferOperationNames {
  readonly download?: string;
  readonly uploadInit?: string;
  readonly uploadPart?: string;
  readonly uploadFinalize?: string;
}

export const DEFAULT_FILE_TRANSFER_OPERATIONS = {
  download: 'file.download',
  uploadInit: 'file.upload.init',
  uploadPart: 'file.upload.part',
  uploadFinalize: 'file.upload.finalize',
} as const;

type ServiceOperation = z.output<typeof ServiceOperationSchema>;

/**
 * Builds standard `ServiceDescriptor` operations for streaming file downloads (`SWFT` v1) and
 * `uploadInChunks` / `createChunkSpool` chunked uploads so every service declares one consistent
 * contract shape and limits.
 */
export function fileTransferOperations(
  options: {
    readonly pathPrefix?: string;
    readonly operations?: FileTransferOperationNames;
    readonly download?:
      | false
      | {
          readonly requestBytes?: number;
          readonly maxBytes?: number;
          readonly openingTimeoutMs?: number;
          readonly lifetimeMs?: number;
        };
    readonly upload?:
      | false
      | {
          readonly timeoutMs?: number;
          readonly responseBytes?: number;
        };
  } = {},
): ServiceOperation[] {
  const prefix = (options.pathPrefix ?? '/wire-files').replace(/\/+$/, '');
  const names = { ...DEFAULT_FILE_TRANSFER_OPERATIONS, ...options.operations };
  const result: ServiceOperation[] = [];
  if (options.download !== false) {
    const dl = options.download ?? {};
    result.push({
      id: names.download,
      path: `${prefix}/download`,
      effect: 'read',
      limits: {
        requestBytes: dl.requestBytes ?? 65_536,
        responseBytes: dl.maxBytes ?? 1024 * 1024 * 1024,
        timeoutMs: dl.openingTimeoutMs ?? SERVICE_MAX_TIMEOUT_MS,
      },
      response: {
        kind: 'stream',
        lifetimeMs: dl.lifetimeMs ?? MAX_STREAM_TIMEOUT_MS,
      },
    });
  }
  if (options.upload !== false) {
    const up = options.upload ?? {};
    const timeoutMs = up.timeoutMs ?? SERVICE_MAX_TIMEOUT_MS;
    const responseBytes = up.responseBytes ?? 65_536;
    result.push(
      {
        id: names.uploadInit,
        path: `${prefix}/upload/init`,
        effect: 'write',
        limits: { requestBytes: 65_536, responseBytes, timeoutMs },
        response: { kind: 'unary' },
      },
      {
        id: names.uploadPart,
        path: `${prefix}/upload/part`,
        effect: 'write',
        limits: { requestBytes: SERVICE_MAX_REQUEST_BYTES, responseBytes, timeoutMs },
        response: { kind: 'unary' },
      },
      {
        id: names.uploadFinalize,
        path: `${prefix}/upload/finalize`,
        effect: 'write',
        limits: { requestBytes: 65_536, responseBytes, timeoutMs },
        response: { kind: 'unary' },
      },
    );
  }
  return result;
}

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder('utf-8', { fatal: true });

function writeUint32BE(target: Uint8Array, offset: number, value: number): void {
  target[offset] = (value >>> 24) & 0xff;
  target[offset + 1] = (value >>> 16) & 0xff;
  target[offset + 2] = (value >>> 8) & 0xff;
  target[offset + 3] = value & 0xff;
}

function readUint32BE(source: Uint8Array, offset: number): number {
  return (
    (((source[offset] ?? 0) << 24) |
      ((source[offset + 1] ?? 0) << 16) |
      ((source[offset + 2] ?? 0) << 8) |
      (source[offset + 3] ?? 0)) >>>
    0
  );
}

/** Encodes the initial `SWFT` v1 header frame preceding any data frames. */
export function encodeFileHeaderFrame(header: FileTransferHeader): Uint8Array {
  const parsed = FileTransferHeaderSchema.parse(header);
  const body = textEncoder.encode(JSON.stringify(parsed));
  if (body.byteLength > MAX_HEADER_BYTES)
    throw new RangeError('file transfer header exceeds maximum byte length');
  const frame = new Uint8Array(10 + body.byteLength);
  frame.set(FILE_TRANSFER_MAGIC, 0);
  frame[4] = FILE_TRANSFER_VERSION;
  frame[5] = 0; // reserved flags
  writeUint32BE(frame, 6, body.byteLength);
  frame.set(body, 10);
  return frame;
}

/** Encodes one raw binary payload frame inside an `SWFT` stream. */
export function encodeFileDataFrame(chunk: Uint8Array): Uint8Array {
  if (chunk.byteLength === 0 || chunk.byteLength > MAX_DATA_FRAME_BYTES)
    throw new RangeError('file transfer data frame length out of bounds');
  const frame = new Uint8Array(5 + chunk.byteLength);
  frame[0] = FRAME_DATA;
  writeUint32BE(frame, 1, chunk.byteLength);
  frame.set(chunk, 5);
  return frame;
}

/** Encodes the terminal integrity trailer carrying exact byte count and SHA-256 hex digest. */
export function encodeFileTrailerFrame(trailer: FileTransferTrailer): Uint8Array {
  const parsed = FileTransferTrailerSchema.parse(trailer);
  const body = textEncoder.encode(JSON.stringify(parsed));
  if (body.byteLength > MAX_TRAILER_BYTES)
    throw new RangeError('file transfer trailer exceeds maximum byte length');
  const frame = new Uint8Array(5 + body.byteLength);
  frame[0] = FRAME_TRAILER;
  writeUint32BE(frame, 1, body.byteLength);
  frame.set(body, 5);
  return frame;
}

export type DecodedFileFrame =
  | { readonly kind: 'header'; readonly header: FileTransferHeader }
  | { readonly kind: 'data'; readonly bytes: Uint8Array }
  | { readonly kind: 'trailer'; readonly trailer: FileTransferTrailer };

/**
 * Incremental pure-`Uint8Array` state machine decoding an `SWFT` v1 framed byte stream.
 * Rejects malformed magic/version, oversize frames, and any trailing bytes after the trailer.
 */
export class FileFrameDecoder {
  private buffer = new Uint8Array(0);
  private phase: 'header' | 'body' | 'done' = 'header';

  push(chunk: Uint8Array): DecodedFileFrame[] {
    if (chunk.byteLength === 0) return [];
    if (this.phase === 'done')
      throw new Error('unexpected bytes after file transfer trailer');
    const merged = new Uint8Array(this.buffer.byteLength + chunk.byteLength);
    merged.set(this.buffer, 0);
    merged.set(chunk, this.buffer.byteLength);
    this.buffer = merged;

    const frames: DecodedFileFrame[] = [];
    let offset = 0;

    while (true) {
      if (this.phase === 'header') {
        if (this.buffer.byteLength - offset < 10) break;
        for (let i = 0; i < 4; i++) {
          if (this.buffer[offset + i] !== FILE_TRANSFER_MAGIC[i])
            throw new Error('invalid file transfer stream header magic');
        }
        if (this.buffer[offset + 4] !== FILE_TRANSFER_VERSION)
          throw new Error(
            `unsupported file transfer protocol version ${this.buffer[offset + 4]}`,
          );
        const metaLen = readUint32BE(this.buffer, offset + 6);
        if (metaLen > MAX_HEADER_BYTES)
          throw new Error('file transfer header frame exceeds limit');
        if (this.buffer.byteLength - offset < 10 + metaLen) break;
        const metaBytes = this.buffer.subarray(offset + 10, offset + 10 + metaLen);
        const raw: unknown = JSON.parse(textDecoder.decode(metaBytes));
        const header = FileTransferHeaderSchema.parse(raw);
        frames.push({ kind: 'header', header });
        offset += 10 + metaLen;
        this.phase = 'body';
        continue;
      }
      if (this.phase === 'body') {
        if (this.buffer.byteLength - offset < 5) break;
        const type = this.buffer[offset];
        const length = readUint32BE(this.buffer, offset + 1);
        if (type === FRAME_DATA) {
          if (length === 0 || length > MAX_DATA_FRAME_BYTES)
            throw new Error('file transfer data frame length out of bounds');
          if (this.buffer.byteLength - offset < 5 + length) break;
          // Slice so downstream consumers receive an owned buffer independent of the parser window.
          frames.push({
            kind: 'data',
            bytes: this.buffer.slice(offset + 5, offset + 5 + length),
          });
          offset += 5 + length;
          continue;
        }
        if (type === FRAME_TRAILER) {
          if (length > MAX_TRAILER_BYTES)
            throw new Error('file transfer trailer frame exceeds limit');
          if (this.buffer.byteLength - offset < 5 + length) break;
          const trailerBytes = this.buffer.subarray(offset + 5, offset + 5 + length);
          const raw: unknown = JSON.parse(textDecoder.decode(trailerBytes));
          const trailer = FileTransferTrailerSchema.parse(raw);
          frames.push({ kind: 'trailer', trailer });
          offset += 5 + length;
          this.phase = 'done';
          if (offset < this.buffer.byteLength)
            throw new Error('unexpected bytes after file transfer trailer');
          break;
        }
        throw new Error(`unknown file transfer frame type ${type}`);
      }
      break;
    }

    this.buffer =
      offset === 0
        ? this.buffer
        : offset >= this.buffer.byteLength
          ? new Uint8Array(0)
          : this.buffer.slice(offset);
    return frames;
  }

  /** Verifies that the stream finished cleanly right after a complete trailer frame. */
  finish(): void {
    if (this.phase !== 'done' || this.buffer.byteLength !== 0)
      throw new Error('file transfer stream ended before integrity trailer');
  }
}
