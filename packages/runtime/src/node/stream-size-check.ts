import {
  FILE_STREAM_BYTES_HEADER,
  FILE_TRANSFER_MAGIC,
  FILE_TRANSFER_VERSION,
} from '../../../contracts/src/service/file-transfer.ts';

const SWFT_HEADER_FLAGS = 0;
const SWFT_PREFIX_BYTES = 10; // 4 magic + 1 version + 1 reserved flags + 4 uint32BE length

function parsePositiveIntHeader(value: string | null): number | null {
  if (value === null) return null;
  const trimmed = value.trim();
  if (!/^\d+$/.test(trimmed)) return null;
  const parsed = Number(trimmed);
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : null;
}

/**
 * Extracts a declared total stream byte count from owner HTTP response headers
 * (`x-stitchwire-stream-bytes` emitted by `createFileStreamResponse`, or standard `content-length`).
 */
export function declaredStreamBytesFromHeaders(headers: Headers): number | null {
  return (
    parsePositiveIntHeader(headers.get(FILE_STREAM_BYTES_HEADER)) ??
    parsePositiveIntHeader(headers.get('content-length'))
  );
}

/**
 * Inspects the first emitted chunk for an `SWFT` v1 file transfer header frame declaring `size`.
 * Allows refusing oversized transfers before sending chunk 0 even when the service uses an older
 * `createFileStreamResponse` that does not emit `x-stitchwire-stream-bytes`.
 */
export function declaredSwftFileBytes(firstChunk: Uint8Array): number | null {
  if (firstChunk.byteLength < SWFT_PREFIX_BYTES) return null;
  for (let i = 0; i < FILE_TRANSFER_MAGIC.byteLength; i += 1) {
    if (firstChunk[i] !== FILE_TRANSFER_MAGIC[i]) return null;
  }
  if (firstChunk[4] !== FILE_TRANSFER_VERSION || firstChunk[5] !== SWFT_HEADER_FLAGS)
    return null;
  const view = new DataView(
    firstChunk.buffer,
    firstChunk.byteOffset,
    firstChunk.byteLength,
  );
  const payloadLen = view.getUint32(6, false);
  if (payloadLen === 0 || SWFT_PREFIX_BYTES + payloadLen > firstChunk.byteLength)
    return null;
  let parsed: unknown;
  try {
    const text = new TextDecoder('utf-8', { fatal: true }).decode(
      firstChunk.subarray(SWFT_PREFIX_BYTES, SWFT_PREFIX_BYTES + payloadLen),
    );
    parsed = JSON.parse(text);
  } catch {
    return null;
  }
  if (typeof parsed !== 'object' || parsed === null || !('size' in parsed)) return null;
  const size = Reflect.get(parsed, 'size');
  if (typeof size !== 'number' || !Number.isSafeInteger(size) || size < 0) return null;
  return SWFT_PREFIX_BYTES + payloadLen + size;
}

/** Formats an explicit pre-transfer refusal naming both the stream size and the exact byte ceiling. */
export function streamLimitDetail(
  declaredBytes: number,
  maxTotal: number,
  brokerMaxBytes: number,
  serviceMaxBytes: number,
): string {
  if (brokerMaxBytes < serviceMaxBytes && declaredBytes > brokerMaxBytes) {
    return `stream size ${declaredBytes} bytes exceeds broker stream limit of ${brokerMaxBytes} bytes`;
  }
  return `stream size ${declaredBytes} bytes exceeds stream limit of ${maxTotal} bytes (broker limit ${brokerMaxBytes} bytes, service limit ${serviceMaxBytes} bytes)`;
}
