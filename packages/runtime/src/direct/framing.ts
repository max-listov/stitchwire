import { MAX_FRAME_BYTES } from '../../../contracts/src/protocol/bounds.ts';
import { SERVICE_MAX_RESPONSE_BYTES } from '../../../contracts/src/service/contracts.ts';
import {
  createLaneCodec,
  LANE_FRAME_HEADER_BYTES,
  type LanePacket,
} from '../transport/lane-codec.ts';

/** 4-byte unsigned big-endian byte length prefix before each `lane-codec` frame on `node:tls`. */
const LENGTH_PREFIX_BYTES = 4;
/** Strict frame cap before `direct:hello` authentication completes (prevents unauthenticated OOM). */
const PRE_AUTH_MAX_FRAME_BYTES = 4_096;
/**
 * Maximum `service:result` payload length routed through the `high` queue.
 * Responses above 16 KiB route through `bulk` with async `drain` backpressure so bursts of 1 MiB
 * service responses never overflow the control queue and never delay small interactive calls.
 */
export const DIRECT_HIGH_PRIORITY_MAX_BYTES = 16 * 1024;
/** Maximum queued control (`high`) frames before failing a completely wedged connection honestly. */
const MAX_HIGH_QUEUE_FRAMES = 4_096;
/**
 * Maximum queued control (`high`) bytes before failing a wedged connection honestly.
 * Only control frames and small RPC responses (<= 16 KiB) enter `high`, so 16 MiB comfortably
 * holds 1,000+ small control/RPC frames while strictly bounding memory on a wedged link.
 */
const MAX_HIGH_QUEUE_BYTES = 16 * 1024 * 1024;
/** Maximum synchronously queued bulk (`stream:chunk`) frames for fire-and-forget callers. */
const MAX_SYNC_BULK_QUEUE_FRAMES = 512;
/** Async backpressure high-water mark (frames) for `sendBulk` producers and large RPC responses. */
const BULK_BACKPRESSURE_FRAMES = 64;
/** Async backpressure high-water mark (bytes) for `sendBulk` producers and large RPC responses. */
const BULK_BACKPRESSURE_BYTES = 256 * 1024;
/**
 * Hard safety ceiling on bulk queue bytes (`64 × SERVICE_MAX_RESPONSE_BYTES = 64 MiB`), matching
 * the broker's default per-caller unary admission ceiling (`maxServiceCallsPerCaller = 64`).
 * With one-at-a-time async backpressure in `sendBulk()`, live bulk buffering stays near
 * `BULK_BACKPRESSURE_BYTES` plus at most one large in-flight frame.
 */
const MAX_BULK_SAFETY_BYTES = 64 * SERVICE_MAX_RESPONSE_BYTES;

/**
 * Stream data and terminal events that share the `bulk` queue so `stream:end` and `stream:error`
 * can NEVER overtake preceding `stream:chunk` frames on the same socket.
 */
const STREAM_ORDERED_EVENTS = new Set([
  'stream:head',
  'stream:chunk',
  'stream:end',
  'stream:error',
]);

const STREAM_TERMINAL_EVENTS = new Set(['stream:end', 'stream:error']);

export type DirectFramePriority = 'high' | 'bulk';

export interface DirectFrame {
  readonly event: string;
  readonly payload: unknown;
}

export interface DirectFrameWriter {
  /** Enqueues one event frame; returns false if the socket is closed or sync bulk cap is reached. */
  send(event: string, payload: unknown, priority?: DirectFramePriority): boolean;
  /** Enqueues a stream-ordered frame, awaiting socket drain on backpressure instead of dropping. */
  sendBulk(event: string, payload: unknown): Promise<boolean>;
  /** Number of frames currently buffered awaiting socket drain. */
  readonly queued: number;
}

/**
 * Length-prefixed binary `lane-codec` transport over a single `node:tls` socket.
 *
 * Security, ordering & backpressure invariants:
 * - Frame length is checked BEFORE allocating a payload buffer (`preAuthLimit` until `markAuthenticated()`,
 *   then `maxFrameBytes + LANE_FRAME_HEADER_BYTES`).
 * - Outbound writes use two independent queues: `high` (control, heartbeats, unary RPCs, SSH,
 *   stream open/window/cancel) and `bulk` (`stream:head`, `stream:chunk`, `stream:end`, `stream:error`).
 * - All stream data + terminal frames share `bulk` in strict FIFO order so `stream:end`/`stream:error`
 *   never overtake buffered chunks, while `high` frames drain ahead of `bulk` so interactive RPCs
 *   stay fast during bulk file transfers.
 * - `sendBulk` applies real async backpressure on socket `drain` rather than dropping chunks; a
 *   control queue that overflows fails and closes the connection honestly instead of silently losing frames.
 */
export interface DirectSocketLike {
  readonly destroyed: boolean;
  readonly writable: boolean;
  write(chunk: Uint8Array): boolean;
  on(event: 'data', listener: (chunk: Buffer | string) => void): unknown;
  on(event: 'drain' | 'close', listener: () => void): unknown;
  off(event: 'data', listener: (chunk: Buffer | string) => void): unknown;
  off(event: 'drain' | 'close', listener: () => void): unknown;
}

export class DirectFramedSocket implements DirectFrameWriter {
  private readonly encoder;
  private readonly decoder;
  private readonly maxEncodedFrameBytes: number;
  private authenticated = false;
  private closed = false;
  private waitingDrain = false;
  private readonly highQueue: Buffer[] = [];
  private highQueuedBytes = 0;
  private readonly bulkQueue: Buffer[] = [];
  private bulkQueuedBytes = 0;
  private readonly bulkWaiters: Array<(ok: boolean) => void> = [];
  private hadPendingWrites = false;
  /** Unconsumed inbound chunks awaiting a complete length-prefixed frame. */
  private chunks: Buffer[] = [];
  private bufferedBytes = 0;

  constructor(
    private readonly socket: DirectSocketLike,
    private readonly handlers: {
      onFrame(frame: DirectFrame): void;
      onProtocolError(detail: string): void;
      /** Fired for every non-empty raw byte chunk received on the socket (including partial large frames). */
      onInboundBytes?(bytes: number): void;
      /** Fired whenever the socket transitions between having queued/waiting outbound writes and being drained. */
      onPendingWritesChange?(): void;
    },
    maxFrameBytes = MAX_FRAME_BYTES,
  ) {
    const codec = createLaneCodec(maxFrameBytes);
    this.encoder = new codec.Encoder();
    this.decoder = new codec.Decoder();
    this.maxEncodedFrameBytes = maxFrameBytes + LANE_FRAME_HEADER_BYTES;
    this.decoder.on('decoded', (packet: LanePacket) => {
      if (
        packet.type !== 2 ||
        !Array.isArray(packet.data) ||
        typeof packet.data[0] !== 'string'
      ) {
        this.fail('direct lane received non-event packet');
        return;
      }
      this.handlers.onFrame({ event: packet.data[0], payload: packet.data[1] });
    });
    this.socket.on('data', this.handleData);
    this.socket.on('drain', this.handleDrain);
    this.socket.on('close', this.handleClose);
  }

  /** Raises the inbound frame limit from `PRE_AUTH_MAX_FRAME_BYTES` to the full lane bound. */
  markAuthenticated(): void {
    this.authenticated = true;
  }

  get queued(): number {
    return this.highQueue.length + this.bulkQueue.length;
  }

  /** True while outbound frames or backpressured `sendBulk()` callers still await socket drain. */
  get hasPendingWrites(): boolean {
    return (
      this.highQueue.length > 0 ||
      this.bulkQueue.length > 0 ||
      this.bulkWaiters.length > 0
    );
  }

  private encodeFrame(event: string, payload: unknown): Buffer | null {
    let encoded: Buffer[];
    try {
      encoded = this.encoder.encode({ type: 2, nsp: '/', data: [event, payload] });
    } catch {
      return null;
    }
    const body = encoded[0];
    if (body === undefined || body.byteLength > this.maxEncodedFrameBytes) return null;
    const framed = Buffer.allocUnsafe(LENGTH_PREFIX_BYTES + body.byteLength);
    framed.writeUInt32BE(body.byteLength, 0);
    body.copy(framed, LENGTH_PREFIX_BYTES);
    return framed;
  }

  send(
    event: string,
    payload: unknown,
    priority: DirectFramePriority = STREAM_ORDERED_EVENTS.has(event) ? 'bulk' : 'high',
  ): boolean {
    if (this.closed || this.socket.destroyed || !this.socket.writable) return false;
    // Stream data and terminal frames ALWAYS stay on the bulk lane so terminals never overtake chunks.
    const effectivePriority: DirectFramePriority = STREAM_ORDERED_EVENTS.has(event)
      ? 'bulk'
      : priority;
    const framed = this.encodeFrame(event, payload);
    if (framed === null) return false;

    if (effectivePriority === 'high') {
      if (
        this.highQueue.length >= MAX_HIGH_QUEUE_FRAMES ||
        this.highQueuedBytes + framed.byteLength > MAX_HIGH_QUEUE_BYTES
      ) {
        this.fail('direct lane control outbound queue overflow');
        return false;
      }
      this.highQueue.push(framed);
      this.highQueuedBytes += framed.byteLength;
      this.flush();
      return true;
    }

    const isTerminal = STREAM_TERMINAL_EVENTS.has(event);
    if (!isTerminal && this.bulkQueue.length >= MAX_SYNC_BULK_QUEUE_FRAMES) {
      return false;
    }
    if (this.bulkQueuedBytes + framed.byteLength > MAX_BULK_SAFETY_BYTES) {
      this.fail('direct lane bulk outbound queue overflow');
      return false;
    }
    this.bulkQueue.push(framed);
    this.bulkQueuedBytes += framed.byteLength;
    this.flush();
    return true;
  }

  async sendBulk(event: string, payload: unknown): Promise<boolean> {
    if (this.closed || this.socket.destroyed || !this.socket.writable) return false;
    const isTerminal = STREAM_TERMINAL_EVENTS.has(event);
    // Re-check in a loop after wakeup so concurrent callers (e.g. 32 x 1 MiB responses) admit
    // one large frame at a time instead of flooding bulkQueue on a single drain event.
    while (!isTerminal && (this.waitingDrain || this.isBulkBackpressured())) {
      const ok = await this.waitForBulkRoom();
      if (!ok || this.closed || this.socket.destroyed || !this.socket.writable) {
        return false;
      }
    }
    const framed = this.encodeFrame(event, payload);
    if (framed === null) return false;
    if (this.bulkQueuedBytes + framed.byteLength > MAX_BULK_SAFETY_BYTES) {
      this.fail('direct lane bulk outbound queue overflow');
      return false;
    }
    this.bulkQueue.push(framed);
    this.bulkQueuedBytes += framed.byteLength;
    this.notifyPendingWritesChange();
    this.flush();
    return !this.closed;
  }

  dispose(): void {
    this.closed = true;
    this.clearOutboundQueues(false);
    this.chunks.length = 0;
    this.bufferedBytes = 0;
    this.socket.off('data', this.handleData);
    this.socket.off('drain', this.handleDrain);
    this.socket.off('close', this.handleClose);
    this.decoder.destroy();
  }

  private isBulkBackpressured(): boolean {
    return (
      this.bulkQueue.length >= BULK_BACKPRESSURE_FRAMES ||
      this.bulkQueuedBytes >= BULK_BACKPRESSURE_BYTES
    );
  }

  private waitForBulkRoom(): Promise<boolean> {
    if (this.closed || this.socket.destroyed || !this.socket.writable) {
      return Promise.resolve(false);
    }
    if (!this.waitingDrain && !this.isBulkBackpressured()) return Promise.resolve(true);
    return new Promise<boolean>((resolve) => {
      this.bulkWaiters.push(resolve);
      this.notifyPendingWritesChange();
    });
  }

  private wakeBulkWaiters(): void {
    // Wake strictly ONE waiter at a time: Promise resolution runs in a microtask, so waking all
    // waiters at once would let 30+ queued 1 MiB responses enqueue simultaneously before flush().
    if (
      this.bulkWaiters.length > 0 &&
      !this.waitingDrain &&
      !this.isBulkBackpressured()
    ) {
      const waiter = this.bulkWaiters.shift();
      waiter?.(true);
    }
    this.notifyPendingWritesChange();
  }

  private notifyPendingWritesChange(): void {
    const pending = this.hasPendingWrites;
    if (pending === this.hadPendingWrites) return;
    this.hadPendingWrites = pending;
    this.handlers.onPendingWritesChange?.();
  }

  private clearOutboundQueues(ok: boolean): void {
    this.highQueue.length = 0;
    this.highQueuedBytes = 0;
    this.bulkQueue.length = 0;
    this.bulkQueuedBytes = 0;
    while (this.bulkWaiters.length > 0) {
      const waiter = this.bulkWaiters.shift();
      waiter?.(ok);
    }
    this.notifyPendingWritesChange();
  }

  private flush(): void {
    if (this.closed || this.waitingDrain || this.socket.destroyed) return;
    while (!this.closed && !this.socket.destroyed) {
      let next: Buffer | undefined;
      if (this.highQueue.length > 0) {
        next = this.highQueue.shift();
        if (next !== undefined) {
          this.highQueuedBytes = Math.max(0, this.highQueuedBytes - next.byteLength);
        }
      } else if (this.bulkQueue.length > 0) {
        next = this.bulkQueue.shift();
        if (next !== undefined) {
          this.bulkQueuedBytes = Math.max(0, this.bulkQueuedBytes - next.byteLength);
        }
      }
      if (next === undefined) {
        this.wakeBulkWaiters();
        return;
      }
      const ok = this.socket.write(next);
      if (!ok) {
        this.waitingDrain = true;
        this.wakeBulkWaiters();
        return;
      }
    }
    this.wakeBulkWaiters();
  }

  private readonly handleDrain = (): void => {
    this.waitingDrain = false;
    this.flush();
  };

  private readonly handleClose = (): void => {
    this.closed = true;
    this.clearOutboundQueues(false);
  };

  private readonly handleData = (chunk: Buffer | string): void => {
    if (this.closed) return;
    const buf = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
    if (buf.byteLength === 0) return;
    this.handlers.onInboundBytes?.(buf.byteLength);
    this.chunks.push(buf);
    this.bufferedBytes += buf.byteLength;
    this.drainInbound();
  };

  private drainInbound(): void {
    while (!this.closed && this.bufferedBytes >= LENGTH_PREFIX_BYTES) {
      const frameLen = this.peekUint32BE();
      const limit = this.authenticated
        ? this.maxEncodedFrameBytes
        : PRE_AUTH_MAX_FRAME_BYTES;
      if (frameLen === 0 || frameLen > limit) {
        this.fail(
          `direct frame length ${frameLen} exceeds ${this.authenticated ? 'lane' : 'pre-auth'} limit ${limit}`,
        );
        return;
      }
      const totalNeeded = LENGTH_PREFIX_BYTES + frameLen;
      if (this.bufferedBytes < totalNeeded) return;
      const payload = this.takeBytes(totalNeeded).subarray(LENGTH_PREFIX_BYTES);
      try {
        this.decoder.add(payload);
      } catch (error) {
        this.fail(
          error instanceof Error ? error.message : 'invalid direct lane frame payload',
        );
        return;
      }
    }
  }

  private peekUint32BE(): number {
    const first = this.chunks[0];
    if (first !== undefined && first.byteLength >= LENGTH_PREFIX_BYTES) {
      return first.readUInt32BE(0);
    }
    const head = Buffer.allocUnsafe(LENGTH_PREFIX_BYTES);
    let copied = 0;
    for (const chunk of this.chunks) {
      const take = Math.min(chunk.byteLength, LENGTH_PREFIX_BYTES - copied);
      chunk.copy(head, copied, 0, take);
      copied += take;
      if (copied === LENGTH_PREFIX_BYTES) break;
    }
    return head.readUInt32BE(0);
  }

  private takeBytes(count: number): Buffer {
    const first = this.chunks[0];
    if (first !== undefined && first.byteLength === count) {
      this.chunks.shift();
      this.bufferedBytes -= count;
      return first;
    }
    if (first !== undefined && first.byteLength > count) {
      const slice = first.subarray(0, count);
      this.chunks[0] = first.subarray(count);
      this.bufferedBytes -= count;
      return slice;
    }
    const out = Buffer.allocUnsafe(count);
    let offset = 0;
    while (offset < count) {
      const chunk = this.chunks[0];
      if (chunk === undefined) break;
      const need = count - offset;
      if (chunk.byteLength <= need) {
        chunk.copy(out, offset);
        offset += chunk.byteLength;
        this.chunks.shift();
      } else {
        chunk.copy(out, offset, 0, need);
        this.chunks[0] = chunk.subarray(need);
        offset += need;
      }
    }
    this.bufferedBytes -= count;
    return out;
  }

  private fail(detail: string): void {
    if (this.closed) return;
    this.closed = true;
    this.clearOutboundQueues(false);
    this.handlers.onProtocolError(detail);
  }
}
