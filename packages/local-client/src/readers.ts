import { z } from 'zod';
import { LOCAL_API_VERSION } from '../../contracts/src/door/common.ts';
import { LocalEventSubscriptionStateSchema } from '../../contracts/src/door/event-lifecycle.ts';
import {
  LocalEventErrorSchema,
  LocalEventFrameSchema,
  LocalEventGapSchema,
  LocalStreamChunkSchema,
  LocalStreamEndSchema,
  LocalStreamErrorSchema,
} from '../../contracts/src/door/results.ts';
import { refusalRefinement } from '../../contracts/src/protocol/failure.ts';
import { lazySchema } from '../../contracts/src/protocol/lazy-schema.ts';
import { canonicalBase64ByteLength } from '../../contracts/src/protocol/payload.ts';
import {
  LocalServiceResultSchema,
  ServiceOutcomeSchema,
} from '../../contracts/src/service/contracts.ts';
import {
  ServiceDiagnosticsSchema,
  ServicePhaseSchema,
} from '../../contracts/src/service/diagnostics.ts';
import {
  type CallResult,
  CallResultSchema,
  PeerResultSchema,
  PublishResultSchema,
  type StatusResult,
  StatusResultSchema,
} from './contracts.ts';
import { WireClientError } from './errors.ts';

const diagnosticsReader = lazySchema(() =>
  ServiceDiagnosticsSchema.extend({
    phases: z.array(ServicePhaseSchema.strip()).max(16),
  }).strip(),
);

export const ServiceResultReaderSchema = lazySchema(() =>
  LocalServiceResultSchema.extend({
    outcome: z.discriminatedUnion('status', [
      ServiceOutcomeSchema.options[0]
        .strip()
        .safeExtend({ diagnostics: diagnosticsReader.optional() }),
      ServiceOutcomeSchema.options[1]
        .strip()
        .safeExtend({ diagnostics: diagnosticsReader.optional() }),
    ]),
  }).strip(),
);

export {
  type CallResult,
  CallResultSchema,
  PeerResultSchema,
  PublishResultSchema,
  type StatusResult,
  StatusResultSchema,
};

const version = lazySchema(() => z.object({ v: z.number().int() }));
export function readResponse<T>(
  schema: z.ZodType<T>,
  value: unknown,
  versioned = true,
): T {
  if (versioned) {
    const result = version.safeParse(value);
    if (result.success && result.data.v !== LOCAL_API_VERSION) {
      throw new WireClientError(
        'version',
        'Unsupported local Wire door version',
        'unknown',
        {
          actualVersion: result.data.v,
        },
      );
    }
  }
  const parsed = schema.safeParse(value);
  if (!parsed.success)
    throw new WireClientError(
      'invalid-response',
      'Invalid Wire response envelope',
      'unknown',
      {
        cause: parsed.error,
      },
    );
  return parsed.data;
}

type NativeFromBase64 = (
  input: string,
  options?: {
    alphabet?: 'base64' | 'base64url';
    lastChunkHandling?: 'loose' | 'strict' | 'stop-before-partial';
  },
) => Uint8Array;

/** A function is all a runtime can say of it; the standard fixes the rest of the signature. */
function isNativeFromBase64(candidate: unknown): candidate is NativeFromBase64 {
  return typeof candidate === 'function';
}

/** Read by name: not every typing this SDK is compiled against declares the method yet. */
const declaredFromBase64: unknown = Reflect.get(Uint8Array, 'fromBase64');
const nativeFromBase64 = isNativeFromBase64(declaredFromBase64)
  ? declaredFromBase64
  : undefined;

function invalidWireDataError(): WireClientError {
  return new WireClientError(
    'invalid-response',
    'Wire payload encoding or byte count is invalid',
    'unknown',
  );
}

type EncodedFrame = { data: string; bytes: number };

/** Strict base64 through the runtime's own decoder. */
function decodeNatively(
  { data, bytes }: EncodedFrame,
  fromBase64: NativeFromBase64,
): Uint8Array {
  const len = data.length;
  if ((len & 3) !== 0) throw invalidWireDataError();
  const pad =
    len === 0
      ? 0
      : data.charCodeAt(len - 1) === 61
        ? data.charCodeAt(len - 2) === 61
          ? 2
          : 1
        : 0;
  const expectedBytes = len === 0 ? 0 : (len >>> 2) * 3 - pad;
  if (expectedBytes !== bytes) throw invalidWireDataError();
  if (len === 0) return new Uint8Array(0);
  let decoded: Uint8Array;
  try {
    decoded = fromBase64(data, {
      alphabet: 'base64',
      lastChunkHandling: 'strict',
    });
  } catch {
    throw invalidWireDataError();
  }
  // Matching `decoded.byteLength === bytes` against `(len >>> 2) * 3 - pad` proves zero skipped
  // ASCII whitespace in addition to strict RFC 4648 alphabet, padding and zero trailing bits.
  if (decoded.byteLength !== bytes) throw invalidWireDataError();
  return decoded;
}

/** The same strictness on a runtime whose `Uint8Array` has no base64 decoder of its own. */
export function decodeThroughBuffer({ data, bytes }: EncodedFrame): Uint8Array {
  if (canonicalBase64ByteLength(data) !== bytes) throw invalidWireDataError();
  const decoded = Buffer.from(data, 'base64');
  if (decoded.byteLength !== bytes) throw invalidWireDataError();
  return decoded;
}

export function decodeWireData(frame: EncodedFrame): Uint8Array {
  return nativeFromBase64 === undefined
    ? decodeThroughBuffer(frame)
    : decodeNatively(frame, nativeFromBase64);
}

export type StreamItem =
  | { kind: 'chunk'; frame: z.output<typeof LocalStreamChunkSchema>; data: Uint8Array }
  | { kind: 'end'; frame: z.output<typeof LocalStreamEndSchema> }
  | { kind: 'error'; frame: z.output<typeof LocalStreamErrorSchema> };
export type EventItem =
  | { kind: 'subscription'; frame: z.output<typeof LocalEventSubscriptionStateSchema> }
  | { kind: 'event'; frame: z.output<typeof LocalEventFrameSchema>; data: Uint8Array }
  | { kind: 'gap'; frame: z.output<typeof LocalEventGapSchema> }
  | { kind: 'error'; frame: z.output<typeof LocalEventErrorSchema> };
/**
 * What a subscription yields when the caller did not ask for `lifecycle` — the topic's own flow.
 *
 * `subscription` frames are opt-in at the request and emitted nowhere else, so a caller who never
 * asked for them cannot receive one; without this type they still had to handle one, and a member
 * added to the full union moved the exhaustive `switch` of every consumer, including those who had
 * opted out of the feature that produced it.
 */
export type EventFlowItem = Exclude<EventItem, { kind: 'subscription' }>;

const shape = lazySchema(() => z.record(z.string(), z.unknown()));
const chunkReader = lazySchema(() => LocalStreamChunkSchema.strip());
const endReader = lazySchema(() => LocalStreamEndSchema.strip());
const streamErrorReader = lazySchema(() =>
  LocalStreamErrorSchema.strip().superRefine(refusalRefinement),
);
const subscriptionReader = lazySchema(() => LocalEventSubscriptionStateSchema.strip());
const eventReader = lazySchema(() => LocalEventFrameSchema.strip());
const gapReader = lazySchema(() => LocalEventGapSchema.strip());
const eventErrorReader = lazySchema(() =>
  LocalEventErrorSchema.strip().superRefine(refusalRefinement),
);

export function readStreamItem(value: unknown): StreamItem {
  const raw = readResponse(shape, value);
  if ('data' in raw) {
    const frame = readResponse(chunkReader, raw);
    return { kind: 'chunk', frame, data: decodeWireData(frame) };
  }
  if ('lastSeq' in raw) return { kind: 'end', frame: readResponse(endReader, raw) };
  return { kind: 'error', frame: readResponse(streamErrorReader, raw) };
}

export function readEventItem(value: unknown): EventItem {
  const raw = readResponse(shape, value);
  if ('subscriptionState' in raw)
    return { kind: 'subscription', frame: readResponse(subscriptionReader, raw) };
  if ('data' in raw) {
    const frame = readResponse(eventReader, raw);
    return { kind: 'event', frame, data: decodeWireData(frame) };
  }
  if ('fromSeq' in raw) {
    const frame = readResponse(gapReader, raw);
    if (
      frame.fromSeq > frame.toSeq ||
      (frame.reason === 'boot-change'
        ? frame.nextBootId === undefined || frame.nextBootId === frame.bootId
        : frame.nextBootId !== undefined)
    )
      throw new WireClientError('invalid-response', 'Invalid Wire gap range', 'unknown');
    return { kind: 'gap', frame };
  }
  return { kind: 'error', frame: readResponse(eventErrorReader, raw) };
}
