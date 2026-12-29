import { parseNDJSON } from 'stitchkit';
import { z } from 'zod';
import {
  StreamChannelSchema,
  type StreamInvoke,
} from '../../../contracts/src/protocol/stream.ts';
import { ProducerFailure } from './stream-failure.ts';

const FramedChunkSchema = z
  .object({
    channel: StreamChannelSchema.default('data'),
    // An empty chunk is not a chunk on the wire, so it is named here and not refused by the broker.
    data: z.string().min(1),
    cursor: z.string().min(1).max(512).nullable().default(null),
  })
  .strict();

/** Sentinel returned when a speculative microtask peek sees no queued chunk ready yet. */
const NOT_READY = Symbol('not-ready');

function awaitReadWithIdleTimeout<T>(
  read: Promise<T>,
  idleTimeoutMs?: number,
): Promise<T> {
  if (idleTimeoutMs === undefined || idleTimeoutMs === 0) return read;
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new ProducerFailure('timeout', 'owner stream idle timeout')),
      idleTimeoutMs,
    );
    read.then(
      (result) => {
        clearTimeout(timer);
        resolve(result);
      },
      (error) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

function concatChunks(parts: readonly Uint8Array[], totalBytes: number): Uint8Array {
  const [only] = parts;
  if (parts.length === 1 && only !== undefined) return only;
  const merged = new Uint8Array(totalBytes);
  let offset = 0;
  for (const part of parts) {
    merged.set(part, offset);
    offset += part.byteLength;
  }
  return merged;
}

export class ProducerSourceReader {
  constructor(
    private readonly invoke: StreamInvoke,
    private readonly send: (
      channel: 'stdout' | 'stderr' | 'data',
      bytes: Uint8Array,
      cursor: string | null,
    ) => Promise<void>,
  ) {}

  async readRaw(
    stream: ReadableStream<Uint8Array> | null,
    channel: 'stdout' | 'stderr' | 'data',
    idleTimeoutMs?: number,
  ): Promise<void> {
    if (stream === null) return;
    const chunkLimit = Math.min(
      this.invoke.limits.maxChunkBytes,
      this.invoke.limits.maxWindowBytes,
    );
    const reader = stream.getReader();
    // Unsettled speculative read preserved across outer iterations so interactive streams keep
    // reading the exact same promise under `idleTimeoutMs` without creating duplicate reads.
    let pendingRead: ReturnType<typeof reader.read> | null = null;
    // Leftover bytes when a read overflows `chunkLimit`, emitted ahead of any further reads.
    let carry: Uint8Array | null = null;
    // Set when a speculative peek observes EOF so the buffered batch flushes before returning.
    let eof = false;
    try {
      for (;;) {
        let initial: Uint8Array;
        if (carry !== null) {
          initial = carry;
          carry = null;
        } else {
          if (eof) return;
          const read = pendingRead ?? reader.read();
          pendingRead = null;
          const { done, value } = await awaitReadWithIdleTimeout(read, idleTimeoutMs);
          if (done) return;
          if (value === undefined || value.byteLength === 0) continue;
          initial = value;
        }

        // Fast path: a full chunk or more needs neither coalescing nor a copy.
        if (initial.byteLength >= chunkLimit) {
          const frame = initial.subarray(0, chunkLimit);
          carry = initial.byteLength === chunkLimit ? null : initial.subarray(chunkLimit);
          await this.send(channel, frame, null);
          continue;
        }

        const parts: Uint8Array[] = [initial];
        let buffered = initial.byteLength;
        while (buffered < chunkLimit && !eof) {
          const nextRead = reader.read();
          // Mark rejections observed on the derived promise so an upstream abort during `send()`
          // or lock release never triggers an unhandled rejection while preserving the error on
          // `nextRead` itself when awaited on the next iteration.
          // tolerates: the rejection stays on `nextRead`, which is awaited on the next iteration
          nextRead.catch(() => {});
          pendingRead = nextRead;
          // Two microtask hops allow a synchronous `ReadableStream` `pull()` to enqueue into
          // `nextRead`, while still stopping with zero timer delay on interactive streams.
          let peek: Awaited<ReturnType<typeof reader.read>> | typeof NOT_READY;
          try {
            peek = await Promise.race([
              nextRead,
              Promise.resolve().then((): typeof NOT_READY => NOT_READY),
            ]);
          } catch {
            // Leave `pendingRead` intact so already-buffered bytes flush first and the next outer
            // iteration surfaces the stream error in causal order.
            break;
          }
          if (peek === NOT_READY) break;
          pendingRead = null;
          if (peek.done) {
            eof = true;
            break;
          }
          if (peek.value === undefined || peek.value.byteLength === 0) continue;
          const remaining = chunkLimit - buffered;
          if (peek.value.byteLength > remaining) {
            parts.push(peek.value.subarray(0, remaining));
            carry = peek.value.subarray(remaining);
            buffered = chunkLimit;
            break;
          }
          parts.push(peek.value);
          buffered += peek.value.byteLength;
        }

        await this.send(channel, concatChunks(parts, buffered), null);
      }
    } finally {
      // tolerates: releasing the lock rejects a read nobody is waiting for any more
      pendingRead?.catch(() => {});
      reader.releaseLock();
    }
  }

  async readFramed(
    stream: ReadableStream<Uint8Array> | null,
    stableCursor: boolean,
  ): Promise<void> {
    if (stream === null) return;
    try {
      for await (const raw of parseNDJSON<unknown>(new Response(stream), {
        maxLineBytes: this.invoke.limits.maxChunkBytes * 2,
        finalLine: 'allow',
      }))
        await this.sendFramedValue(raw, stableCursor);
    } catch (error) {
      if (error instanceof ProducerFailure) throw error;
      throw new ProducerFailure(
        error instanceof RangeError ? 'limit' : 'error',
        error instanceof RangeError
          ? 'framed producer line exceeds the bounded parser buffer'
          : 'producer emitted invalid bounded NDJSON',
      );
    }
  }

  private async sendFramedValue(raw: unknown, stableCursor: boolean): Promise<void> {
    const parsed = FramedChunkSchema.safeParse(raw);
    if (!parsed.success) {
      /**
       * Name what was wrong, not just that something was.
       *
       * A profile whose `argv` prints the event itself rather than the `{ channel?, data, cursor }`
       * envelope this mode expects is a one-word mistake in a config, and it cannot be caught before
       * the producer runs — nothing knows what a program will print until it prints. So the only
       * place it can be made cheap is here, in what the failure says. "invalid framed chunk" sent
       * the reader to the transport; the issue path sends them to the flag.
       */
      const issue = parsed.error.issues[0];
      const where =
        issue === undefined ? 'unknown field' : `'${issue.path.join('.') || '(root)'}'`;
      throw new ProducerFailure(
        'error',
        `producer emitted an invalid framed chunk at ${where}: ${issue?.message ?? 'does not match { channel?, data, cursor }'} — an ndjson profile expects the envelope, not the payload`,
      );
    }
    if (stableCursor && parsed.data.cursor === null) {
      throw new ProducerFailure(
        'error',
        'stable-cursor producer emitted a chunk without a cursor',
      );
    }
    const bytes = new TextEncoder().encode(parsed.data.data);
    if (
      bytes.byteLength >
      Math.min(this.invoke.limits.maxChunkBytes, this.invoke.limits.maxWindowBytes)
    ) {
      throw new ProducerFailure(
        'limit',
        'framed chunk exceeds the per-chunk byte ceiling',
      );
    }
    await this.send(parsed.data.channel, bytes, parsed.data.cursor);
  }
}
