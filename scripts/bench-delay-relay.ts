import { connect, createServer, type Socket } from 'node:net';
import { listenLoopback } from '../test/support.ts';

export interface DelayedRelay {
  readonly port: number;
  close(): void;
}

interface QueuedFrame {
  readonly due: number;
  readonly data: Uint8Array | null;
}

/**
 * Ordered TCP latency proxy for reproducible WAN throughput benchmarks on localhost.
 * Preserves byte order per direction by draining one FIFO queue per half-connection.
 */
export async function delayedRelay(
  upstreamPort: number,
  oneWayMs: number,
): Promise<DelayedRelay> {
  const open = new Set<Socket>();
  const timers = new Set<ReturnType<typeof setTimeout>>();

  const pipeDelayed = (from: Socket, to: Socket): void => {
    const queue: QueuedFrame[] = [];
    let timer: ReturnType<typeof setTimeout> | null = null;

    const drain = (): void => {
      timer = null;
      const now = performance.now();
      while (queue.length > 0 && (queue[0]?.due ?? Number.POSITIVE_INFINITY) <= now) {
        const item = queue.shift();
        if (item === undefined || to.destroyed) continue;
        if (item.data === null) to.end();
        else to.write(item.data);
      }
      if (queue.length > 0 && !to.destroyed) {
        const wait = Math.max(1, Math.ceil((queue[0]?.due ?? now) - now));
        const next = setTimeout((): void => {
          timers.delete(next);
          drain();
        }, wait);
        timers.add(next);
        timer = next;
      }
    };

    const enqueue = (data: Uint8Array | null): void => {
      const now = performance.now();
      const lastDue = queue.at(-1)?.due ?? now;
      queue.push({ due: Math.max(lastDue, now + oneWayMs), data });
      if (timer === null) drain();
    };

    from.on('data', (chunk: Uint8Array): void => enqueue(new Uint8Array(chunk)));
    from.on('end', (): void => enqueue(null));
  };

  const server = createServer((client: Socket): void => {
    client.setNoDelay(true);
    const upstream = connect(upstreamPort, '127.0.0.1');
    upstream.setNoDelay(true);
    for (const socket of [client, upstream]) {
      open.add(socket);
      socket.on('close', (): void => {
        open.delete(socket);
      });
      socket.on('error', (): void => {
        socket.destroy();
      });
    }
    pipeDelayed(client, upstream);
    pipeDelayed(upstream, client);
  });

  const port = await listenLoopback(server);
  return {
    port,
    close: (): void => {
      for (const timer of timers) clearTimeout(timer);
      timers.clear();
      for (const socket of open) socket.destroy();
      open.clear();
      server.close();
    },
  };
}
