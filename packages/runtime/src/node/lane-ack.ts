import {
  type StreamAck,
  StreamAckSchema,
} from '../../../contracts/src/protocol/stream.ts';
import { LANE_ACK_TIMEOUT_MS } from './lane-contract.ts';

/** One bounded stream acknowledgement. Offline dispatch, lane disconnect and timeout settle once; late acks are ignored. */
export function laneStreamAck(
  emit: (resolve: (ack: StreamAck) => void) => boolean,
  timeoutMs = LANE_ACK_TIMEOUT_MS,
  signal?: AbortSignal,
): Promise<StreamAck> {
  if (signal?.aborted === true) {
    return Promise.resolve(
      StreamAckSchema.parse({ ok: false, detail: 'lane disconnected' }),
    );
  }
  return new Promise((resolve) => {
    let settled = false;
    const onAbort = (): void => {
      settle(StreamAckSchema.parse({ ok: false, detail: 'lane disconnected' }));
    };
    const settle = (ack: StreamAck): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
      resolve(ack);
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    const timer = setTimeout(
      () =>
        settle(
          StreamAckSchema.parse({
            ok: false,
            detail: 'broker stream acknowledgement timed out',
          }),
        ),
      timeoutMs,
    );
    if (!emit(settle))
      settle(StreamAckSchema.parse({ ok: false, detail: 'not connected to the broker' }));
  });
}
