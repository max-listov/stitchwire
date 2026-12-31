import { SSH_MAX_CHUNK_BYTES } from '../../../contracts/src/protocol/ssh.ts';

/** Local Unix-door upgrade protocol identifier between `stitchwire ssh-proxy` and `stitchwire agent`. */
export const SSH_DOOR_UPGRADE_PROTOCOL = 'stitchwire-ssh-v1';
export const SSH_DOOR_UPGRADE_PATH = '/ssh/proxy';

const SSH_DOOR_FRAME_HEADER_BYTES = 5;
export const SSH_DOOR_FRAME_DATA = 1;
export const SSH_DOOR_FRAME_HALF_CLOSE = 2;
export const SSH_DOOR_FRAME_CLOSE = 3;

const MAX_CONTROL_FRAME_BYTES = 4_096;

export type SshDoorFrame =
  | {
      readonly type: typeof SSH_DOOR_FRAME_DATA;
      readonly payload: Uint8Array<ArrayBuffer>;
    }
  | { readonly type: typeof SSH_DOOR_FRAME_HALF_CLOSE }
  | {
      readonly type: typeof SSH_DOOR_FRAME_CLOSE;
      readonly payload: Uint8Array<ArrayBuffer>;
    };

export function encodeSshDoorFrame(
  type:
    | typeof SSH_DOOR_FRAME_DATA
    | typeof SSH_DOOR_FRAME_HALF_CLOSE
    | typeof SSH_DOOR_FRAME_CLOSE,
  payload: Uint8Array = new Uint8Array(0),
): Buffer {
  const frame = Buffer.allocUnsafe(SSH_DOOR_FRAME_HEADER_BYTES + payload.byteLength);
  frame[0] = type;
  frame.writeUInt32BE(payload.byteLength, 1);
  if (payload.byteLength > 0) frame.set(payload, SSH_DOOR_FRAME_HEADER_BYTES);
  return frame;
}

/**
 * Incremental decoder for `[type:1B][length:4B BE][payload]` frames over a raw duplex Unix socket.
 */
export class SshDoorFrameDecoder {
  private buffer: Buffer<ArrayBufferLike> = Buffer.alloc(0);

  push(chunk: Uint8Array): SshDoorFrame[] {
    if (chunk.byteLength === 0) return [];
    const incoming = Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
    this.buffer =
      this.buffer.byteLength === 0 ? incoming : Buffer.concat([this.buffer, incoming]);
    const frames: SshDoorFrame[] = [];

    while (this.buffer.byteLength >= SSH_DOOR_FRAME_HEADER_BYTES) {
      const type = this.buffer[0];
      const length = this.buffer.readUInt32BE(1);
      if (type === SSH_DOOR_FRAME_DATA) {
        if (length === 0 || length > SSH_MAX_CHUNK_BYTES) {
          throw new Error(`invalid ssh door DATA frame length ${length}`);
        }
      } else if (type === SSH_DOOR_FRAME_HALF_CLOSE) {
        if (length !== 0) {
          throw new Error(`invalid ssh door HALF_CLOSE frame length ${length}`);
        }
      } else if (type === SSH_DOOR_FRAME_CLOSE) {
        if (length > MAX_CONTROL_FRAME_BYTES) {
          throw new Error(`invalid ssh door CLOSE frame length ${length}`);
        }
      } else {
        throw new Error(`unknown ssh door frame type ${String(type)}`);
      }

      const total = SSH_DOOR_FRAME_HEADER_BYTES + length;
      if (this.buffer.byteLength < total) break;

      if (type === SSH_DOOR_FRAME_HALF_CLOSE) {
        frames.push({ type });
      } else {
        const owned = new Uint8Array(length);
        owned.set(this.buffer.subarray(SSH_DOOR_FRAME_HEADER_BYTES, total));
        frames.push({ type, payload: owned });
      }
      this.buffer =
        total === this.buffer.byteLength ? Buffer.alloc(0) : this.buffer.subarray(total);
    }
    return frames;
  }
}
