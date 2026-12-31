import { z } from 'zod';
import { MAX_ARG_BYTES, MAX_STDIN_BYTES } from './bounds.ts';
import { lazySchema } from './lazy-schema.ts';

const utf8Encoder = new TextEncoder();
/** One reused scratch buffer: the count encodes into it slice by slice and keeps nothing. */
const utf8Scratch = new Uint8Array(64 * 1024);
/** A slice of at most a third of the buffer always fits: one UTF-16 unit is at most three bytes. */
const UTF8_SLICE_UNITS = Math.floor(utf8Scratch.length / 3);

/**
 * The UTF-8 byte length of a string, as an encoder writes it (a lone surrogate is U+FFFD, three
 * bytes). Browser-safe, no `Buffer`. Strings up to `UTF8_SLICE_UNITS` encode in one call with zero
 * slicing; larger strings encode slice by slice into one reused buffer instead of encoding the
 * whole string: the schemas count every command's output, up to megabytes, and a copy per count is
 * garbage of that size (`benchmark:utf8-length` measures both).
 */
export function utf8ByteLength(value: string): number {
  const len = value.length;
  if (len === 0) return 0;
  // Every UTF-16 unit encodes to at most 3 UTF-8 bytes, so one slice fits inside `utf8Scratch`.
  if (len <= UTF8_SLICE_UNITS) return utf8Encoder.encodeInto(value, utf8Scratch).written;
  let bytes = 0;
  for (let start = 0; start < len; ) {
    let end = Math.min(len, start + UTF8_SLICE_UNITS);
    // A slice never ends between the two halves of a surrogate pair, which would count each as lone.
    const last = value.charCodeAt(end - 1);
    if (end < len && last >= 0xd800 && last <= 0xdbff) end -= 1;
    bytes += utf8Encoder.encodeInto(value.slice(start, end), utf8Scratch).written;
    start = end;
  }
  return bytes;
}

/**
 * ASCII lookup table mapping canonical RFC 4648 base64 characters to their 6-bit value (`0..63`),
 * or `-1` for any non-base64 byte. Used for O(1) canonical trailing-bit verification.
 */
const BASE64_VALUES = new Int8Array(128).fill(-1);
for (let i = 0; i < 26; i += 1) {
  BASE64_VALUES[65 + i] = i;
  BASE64_VALUES[97 + i] = 26 + i;
}
for (let i = 0; i < 10; i += 1) BASE64_VALUES[48 + i] = 52 + i;
BASE64_VALUES[43] = 62;
BASE64_VALUES[47] = 63;

/**
 * Non-backtracking RFC 4648 base64 alphabet and trailing-padding gate (rejects whitespace,
 * URL-safe `-`/`_`, mid-string `=`, three or more `=`, and non-ASCII without group backtracking).
 */
const CANONICAL_BASE64_SHAPE = /^[A-Za-z0-9+/]+={0,2}$/;

/**
 * Returns the exact decoded byte count of a canonical RFC 4648 base64 string, or `-1` when invalid
 * or non-canonical (including malformed padding, whitespace, URL-safe alphabet, or non-zero trailing
 * pad bits such as `AR==` or `AAB=`). Zero allocations, browser-safe.
 */
export function canonicalBase64ByteLength(data: string): number {
  const len = data.length;
  if (len === 0) return 0;
  if ((len & 3) !== 0) return -1;
  if (!CANONICAL_BASE64_SHAPE.test(data)) return -1;
  const pad =
    data.charCodeAt(len - 1) === 61 ? (data.charCodeAt(len - 2) === 61 ? 2 : 1) : 0;
  if (pad === 2) {
    // Two `=` pads leave 4 unused trailing bits in the preceding 6-bit symbol; canonical base64 zeroes them.
    const value = BASE64_VALUES[data.charCodeAt(len - 3)] ?? -1;
    if ((value & 0x0f) !== 0) return -1;
  } else if (pad === 1) {
    // One `=` pad leaves 2 unused trailing bits in the preceding 6-bit symbol; canonical base64 zeroes them.
    const value = BASE64_VALUES[data.charCodeAt(len - 2)] ?? -1;
    if ((value & 0x03) !== 0) return -1;
  }
  return (len >>> 2) * 3 - pad;
}

/**
 * Encodes raw bytes to canonical RFC 4648 base64. Uses native `Buffer` in Bun/Node and falls back
 * to `btoa` in browser runtimes where `Buffer` is absent.
 */
export function encodeBase64(bytes: Uint8Array): string {
  if (typeof Buffer !== 'undefined') {
    return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString(
      'base64',
    );
  }
  let binary = '';
  const step = 0x8000;
  for (let offset = 0; offset < bytes.byteLength; offset += step) {
    const slice = bytes.subarray(offset, Math.min(offset + step, bytes.byteLength));
    binary += String.fromCharCode(...slice);
  }
  return btoa(binary);
}

/** One argument of a command or stream profile: non-empty, within the argument byte bound. */
export const BoundedArgSchema = lazySchema(() => z.string().min(1).max(MAX_ARG_BYTES));

/** `data` must be canonical base64 of exactly `bytes` bytes: what is declared is what was sent. */
export function base64PayloadRefinement(
  value: { data: string; bytes: number },
  ctx: z.RefinementCtx,
): void {
  const decodedBytes = canonicalBase64ByteLength(value.data);
  if (decodedBytes < 0) {
    ctx.addIssue({
      code: 'custom',
      path: ['data'],
      message: 'data must be canonical base64',
    });
    return;
  }
  if (decodedBytes !== value.bytes) {
    ctx.addIssue({
      code: 'custom',
      path: ['bytes'],
      message: 'bytes must match decoded data length',
    });
  }
}

/**
 * The byte bounds on what a caller hands a command or a stream profile: the arguments joined by NUL
 * (`name` is the field they live in) and the stdin body. `path` locates the object that holds them.
 */
export function addInputBoundIssues(
  ctx: z.RefinementCtx,
  input: {
    name: 'argv' | 'args';
    values: readonly string[];
    stdin: string | null;
    path?: readonly string[];
  },
): void {
  const path = input.path ?? [];
  if (utf8ByteLength(input.values.join('\0')) > MAX_ARG_BYTES) {
    ctx.addIssue({
      code: 'custom',
      path: [...path, input.name],
      message: `${input.name} exceeds ${MAX_ARG_BYTES} bytes`,
    });
  }
  if (input.stdin !== null && utf8ByteLength(input.stdin) > MAX_STDIN_BYTES) {
    ctx.addIssue({
      code: 'custom',
      path: [...path, 'stdin'],
      message: `stdin exceeds ${MAX_STDIN_BYTES} bytes`,
    });
  }
}
