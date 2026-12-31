import { parseNDJSON } from 'stitchkit/streams';
import { WireClientError } from './errors.ts';
import { checkResponse, type DoorPath, openDoor } from './http.ts';
import type { ClientSession, Operation } from './operation.ts';

export interface WireFeed<T> extends AsyncIterableIterator<T> {
  close(): void;
  return(): Promise<IteratorResult<T>>;
}

/** The handle around a source: one read at a time, and nothing after it was closed. */
export function feedOf<T>(source: AsyncGenerator<T>, stop: () => void): WireFeed<T> {
  let closed = false;
  let pending = false;
  const close = (): void => {
    closed = true;
    stop();
  };
  return {
    [Symbol.asyncIterator]() {
      return this;
    },
    async next() {
      if (pending)
        throw new WireClientError(
          'capacity',
          'Concurrent feed reads are not supported',
          'not-sent',
        );
      if (closed) return { done: true, value: undefined };
      pending = true;
      try {
        return await source.next();
      } finally {
        pending = false;
      }
    },
    async return() {
      close();
      return await source.return(undefined);
    },
    close,
  };
}

export function createFeed<T>(
  session: ClientSession,
  path: DoorPath,
  body: unknown,
  parse: (value: unknown) => T,
  isTerminal: (item: T) => boolean,
  signal?: AbortSignal,
  durationMs?: number,
  confirmsOpen?: (item: T) => boolean,
): WireFeed<T> {
  let operation: Operation | undefined;
  const source = (async function* () {
    operation = session.begin(signal);
    operation.deadline(session.options.openTimeoutMs);
    const current = operation;
    try {
      const response = await openDoor(
        session,
        current,
        path,
        body,
        current.controller.signal,
      );
      if (confirmsOpen === undefined) current.clearDeadline();
      if (durationMs !== undefined) current.deadline(durationMs);
      checkResponse(response, 'ndjson');
      if (response.body === null) {
        throw new WireClientError('unexpected-eof', 'Wire stream has no body', 'unknown');
      }
      const frames = parseNDJSON<unknown>(response.body, {
        maxLineBytes: session.options.maxFrameBytes,
        finalLine: 'require-newline',
        signal: current.controller.signal,
      });
      try {
        for await (const parsedJson of frames) {
          if (current.controller.signal.aborted) {
            throw current.error(current.controller.signal.reason);
          }
          const item = parse(parsedJson);
          if (confirmsOpen?.(item)) current.clearDeadline();
          if (isTerminal(item)) {
            // Release the client's admission slot before yielding the terminal frame and stop
            // reading any trailing frames without replaying.
            current.finish();
            // tolerates: stream already reached its declared terminal frame; cancel is best-effort
            await frames.return(undefined).catch(() => undefined);
            yield item;
            return;
          }
          yield item;
        }
        if (current.controller.signal.aborted) {
          throw current.error(current.controller.signal.reason);
        }
        throw new WireClientError(
          'unexpected-eof',
          'Wire stream ended before terminal frame',
          'unknown',
        );
      } finally {
        // tolerates: generator may already be closed on normal exit or abort
        await frames.return(undefined).catch(() => undefined);
      }
    } catch (error) {
      throw current.error(error);
    } finally {
      current.controller.abort();
      current.finish();
    }
  })();
  return feedOf(source, () => {
    operation?.abort('cancelled');
    operation?.finish();
  });
}
