import type { StreamChannel } from '../../../contracts/src/protocol/stream.ts';

function takeSlice(
  parts: Uint8Array[],
  bufferedBytes: number,
  limit: number,
): { chunk: Uint8Array; remainingBytes: number } {
  const target = Math.min(bufferedBytes, limit);
  const first = parts[0];
  if (first !== undefined && first.byteLength === target) {
    parts.shift();
    return { chunk: first, remainingBytes: bufferedBytes - target };
  }
  if (first !== undefined && first.byteLength > target) {
    const chunk = first.subarray(0, target);
    parts[0] = first.subarray(target);
    return { chunk, remainingBytes: bufferedBytes - target };
  }
  const merged = new Uint8Array(target);
  let offset = 0;
  while (offset < target && parts.length > 0) {
    const head = parts[0];
    if (head === undefined) break;
    const needed = target - offset;
    if (head.byteLength <= needed) {
      merged.set(head, offset);
      offset += head.byteLength;
      parts.shift();
    } else {
      merged.set(head.subarray(0, needed), offset);
      parts[0] = head.subarray(needed);
      offset += needed;
    }
  }
  return { chunk: merged, remainingBytes: bufferedBytes - target };
}

/**
 * Minimum read size eligible to wait for coalescing while a prior chunk is in flight.
 * Matches macOS's default Unix stream socket buffer (`net.local.stream.sendspace = 8192`): a read
 * of 8 KiB or more indicates a full socket buffer with more bulk data already queued, whereas any
 * shorter read indicates the sender finished a message and must flush immediately together with
 * any buffered bytes so messages under 8 KiB never wait on a round-trip ACK.
 */
const COALESCE_FULL_READ_BYTES = 8 * 1024;

/**
 * Coalesces full socket reads (>= `minBufferChunkBytes`) up to `maxChunkBytes` without timers while
 * a previous chunk is already waiting on credit or broker acknowledgement. Any shorter read
 * (< `minBufferChunkBytes`), idle-stream chunk, cursor-bearing frame, or channel boundary (`stdout`
 * vs `stderr`) flushes immediately together with buffered bytes.
 */
export class StreamChunkCoalescer {
  private channel: StreamChannel | null = null;
  private parts: Uint8Array[] = [];
  private bufferedBytes = 0;
  private readonly minBufferChunkBytes: number;

  constructor(
    private readonly maxChunkBytes: number,
    private readonly emit: (
      channel: StreamChannel,
      bytes: Uint8Array,
      cursor: string | null,
    ) => Promise<void>,
    private readonly isBusy: () => boolean,
    minBufferChunkBytes = COALESCE_FULL_READ_BYTES,
  ) {
    this.minBufferChunkBytes = Math.min(minBufferChunkBytes, maxChunkBytes);
  }

  hasBuffered(): boolean {
    return this.bufferedBytes > 0;
  }

  push(channel: StreamChannel, bytes: Uint8Array, cursor: string | null): Promise<void> {
    if (bytes.byteLength === 0) return Promise.resolve();
    if (cursor !== null) {
      const prior = this.flush();
      const current = this.emit(channel, bytes, cursor);
      return prior === null ? current : Promise.all([prior, current]).then(() => {});
    }
    const pendingPromises: Array<Promise<void>> = [];
    if (this.channel !== null && this.channel !== channel) {
      const prior = this.flush();
      if (prior !== null) pendingPromises.push(prior);
    }
    const shortRead = bytes.byteLength < this.minBufferChunkBytes;
    if (
      (shortRead || !this.isBusy()) &&
      this.bufferedBytes === 0 &&
      bytes.byteLength <= this.maxChunkBytes
    ) {
      const direct = this.emit(channel, bytes, null);
      if (pendingPromises.length === 0) return direct;
      pendingPromises.push(direct);
      return Promise.all(pendingPromises).then(() => {});
    }

    this.channel = channel;
    this.parts.push(bytes);
    this.bufferedBytes += bytes.byteLength;

    while (this.bufferedBytes >= this.maxChunkBytes) {
      const { chunk, remainingBytes } = takeSlice(
        this.parts,
        this.bufferedBytes,
        this.maxChunkBytes,
      );
      this.bufferedBytes = remainingBytes;
      if (this.bufferedBytes === 0) this.channel = null;
      pendingPromises.push(this.emit(channel, chunk, null));
    }

    if (this.bufferedBytes > 0 && (shortRead || !this.isBusy())) {
      const tail = this.flush();
      if (tail !== null) pendingPromises.push(tail);
    }

    if (pendingPromises.length === 0) return Promise.resolve();
    if (pendingPromises.length === 1 && pendingPromises[0] !== undefined)
      return pendingPromises[0];
    return Promise.all(pendingPromises).then(() => {});
  }

  flush(): Promise<void> | null {
    if (this.bufferedBytes === 0 || this.channel === null) return null;
    const channel = this.channel;
    const emitted: Array<Promise<void>> = [];
    while (this.bufferedBytes > 0) {
      const { chunk, remainingBytes } = takeSlice(
        this.parts,
        this.bufferedBytes,
        this.maxChunkBytes,
      );
      this.bufferedBytes = remainingBytes;
      emitted.push(this.emit(channel, chunk, null));
    }
    this.channel = null;
    if (emitted.length === 1 && emitted[0] !== undefined) return emitted[0];
    return Promise.all(emitted).then(() => {});
  }

  discard(): void {
    this.parts = [];
    this.bufferedBytes = 0;
    this.channel = null;
  }
}
