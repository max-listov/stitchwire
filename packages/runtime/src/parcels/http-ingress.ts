import { randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { rename, rm } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { wireLogger } from '../logger.ts';
import type { ParcelDrop, ParcelHttpVerb, ParcelPart, ParcelStore } from './store.ts';

export interface ParcelHttpOptions {
  readonly host: string;
  readonly port: number;
  readonly bodyIdleTimeoutMs: number;
  readonly maxConcurrentUploads: number;
}

export interface ParcelHttpServer {
  readonly url: string;
  readonly port: number;
  readonly activeUploads: () => number;
  stop(): Promise<void>;
}

/**
 * Loopback HTTP upload ingress for `stitchwire parcels`.
 *
 * Accepts ONLY `PUT /parcels/<dropId>/<index>?until=<ms>&sig=<hex>`:
 * - Verifies method, path, HMAC signature, expiry, announced `content-length`, and upload concurrency
 *   ceiling BEFORE reading a single byte of the request body.
 * - Streams directly to a `0600` `.partial` file with a per-upload body idle timer (`60 s` default)
 *   and strict exact-length enforcement, then atomically renames into place.
 * - Logs only non-secret identifiers (`dropId`, `index`, `bytes`, `reason`) — never URLs, signatures,
 *   or payload bytes.
 */
export async function startParcelHttpIngress(
  store: ParcelStore,
  options: ParcelHttpOptions,
): Promise<ParcelHttpServer> {
  let activeUploads = 0;

  const answer = (response: ServerResponse, status: number, body: unknown): void => {
    response.writeHead(status, { 'content-type': 'application/json' });
    response.end(JSON.stringify(body));
  };

  /** Refuses before reading the body: replies with `connection: close` so the stream ends at once. */
  const refuse = (
    response: ServerResponse,
    status: number,
    reason: string,
    extraHeaders?: Record<string, string>,
  ): void => {
    response.writeHead(status, {
      'content-type': 'application/json',
      connection: 'close',
      ...extraHeaders,
    });
    response.end(JSON.stringify({ reason }));
  };

  const receivePart = async (
    request: IncomingMessage,
    response: ServerResponse,
    drop: ParcelDrop,
    index: number,
    part: ParcelPart,
  ): Promise<void> => {
    // Idempotent repeat of a part that already landed or was released.
    if (part.state !== 'waiting') {
      request.resume();
      answer(response, 200, { state: part.state });
      return;
    }
    if (request.headers['content-length'] !== String(part.bytes)) {
      refuse(response, 400, 'length-is-not-the-announced-one');
      return;
    }
    if (activeUploads >= options.maxConcurrentUploads) {
      wireLogger.warn('[wire:parcels] upload refused: concurrency limit reached', {
        dropId: drop.id,
        index,
        activeUploads,
        maxConcurrentUploads: options.maxConcurrentUploads,
      });
      refuse(response, 503, 'busy');
      return;
    }

    activeUploads += 1;
    const temporary = `${store.fileOf(drop, index)}.${randomUUID()}.partial`;
    let received = 0;
    let idleTimedOut = false;
    let idleTimer: ReturnType<typeof setTimeout> | undefined;

    const resetIdleTimer = (): void => {
      clearTimeout(idleTimer);
      idleTimer = setTimeout(() => {
        idleTimedOut = true;
        wireLogger.warn('[wire:parcels] upload aborted: body idle timeout', {
          dropId: drop.id,
          index,
          receivedBytes: received,
          expectedBytes: part.bytes,
          idleTimeoutMs: options.bodyIdleTimeoutMs,
        });
        const abortUpload = () => {
          if (!request.destroyed) request.destroy(new Error('upload body idle timeout'));
        };
        if (!response.headersSent && !response.destroyed) {
          response.writeHead(408, {
            'content-type': 'application/json',
            connection: 'close',
          });
          response.end(JSON.stringify({ reason: 'body-timeout' }), abortUpload);
          setTimeout(abortUpload, 250).unref();
        } else {
          abortUpload();
        }
      }, options.bodyIdleTimeoutMs);
      idleTimer.unref();
    };

    const guard = new Transform({
      transform(chunk: Buffer, _encoding, done) {
        resetIdleTimer();
        received += chunk.byteLength;
        if (received > part.bytes) {
          done(new Error(`received ${received} exceeds announced ${part.bytes}`));
          return;
        }
        done(null, chunk);
      },
    });

    try {
      resetIdleTimer();
      await pipeline(request, guard, createWriteStream(temporary, { mode: 0o600 }));
      clearTimeout(idleTimer);
      if (idleTimedOut || received !== part.bytes) {
        throw new Error(`received ${received} of ${part.bytes}`);
      }
      if (!store.hasDrop(drop.id)) {
        throw new Error('parcel released while upload was in flight');
      }
      const targetPath = store.fileOf(drop, index);
      await rename(temporary, targetPath);
      const currentState = drop.parts.get(index)?.state;
      if (currentState === 'released' || !store.hasDrop(drop.id)) {
        await rm(targetPath, { force: true });
        answer(response, 200, { state: 'released' });
        return;
      }
      let finalState: ReturnType<ParcelStore['markReady']>;
      try {
        finalState = store.markReady(drop, index);
      } catch (markError) {
        // Remove the renamed part file when persisting `meta.json` fails so disk and memory stay aligned.
        await rm(targetPath, { force: true });
        throw markError;
      }
      answer(response, 201, { state: finalState });
    } catch (error) {
      clearTimeout(idleTimer);
      await rm(temporary, { force: true });
      if (!idleTimedOut) {
        wireLogger.warn('[wire:parcels] upload incomplete', {
          dropId: drop.id,
          index,
          receivedBytes: received,
          expectedBytes: part.bytes,
          reason: String(error).slice(0, 200),
        });
      }
      if (!response.headersSent && !response.destroyed) {
        refuse(
          response,
          idleTimedOut ? 408 : 400,
          idleTimedOut ? 'body-timeout' : 'incomplete',
        );
      } else if (!response.destroyed) {
        response.destroy();
      }
    } finally {
      clearTimeout(idleTimer);
      activeUploads -= 1;
    }
  };

  const sendPart = async (
    response: ServerResponse,
    drop: ParcelDrop,
    index: number,
    part: ParcelPart,
  ): Promise<void> => {
    if (part.state !== 'ready') {
      refuse(response, part.state === 'waiting' ? 409 : 410, part.state);
      return;
    }
    const source = createReadStream(store.fileOf(drop, index));
    // Wait for the file descriptor to open before writing 200 headers so a concurrent release maps to 410.
    const opened = await new Promise<boolean>((resolve) => {
      source.once('open', () => resolve(true));
      source.once('error', () => resolve(false));
    });
    if (!opened) {
      source.destroy();
      if (!response.headersSent && !response.destroyed) {
        refuse(response, 410, 'released');
      }
      return;
    }
    const socket = response.socket;
    const socketBytesBefore = socket?.bytesWritten ?? 0;
    let pipedBytes = 0;
    const meter = new Transform({
      transform(chunk: Buffer, _encoding, done) {
        pipedBytes += chunk.byteLength;
        done(null, chunk);
      },
    });
    response.writeHead(200, {
      'content-type': 'application/octet-stream',
      'content-length': part.bytes,
      'cache-control': 'no-store',
    });
    try {
      await pipeline(source, meter, response);
    } catch (error) {
      // A reader that closes the TCP connection immediately after receiving the final byte can
      // trigger `ERR_STREAM_PREMATURE_CLOSE` even though every byte was already flushed to the
      // socket. Only log an interruption when fewer than `part.bytes` were actually delivered.
      const bufferedInResponse = response.writableLength;
      const flushedByResponse = Math.max(0, pipedBytes - bufferedInResponse);
      const socketDelta =
        socket === null
          ? flushedByResponse
          : Math.max(0, socket.bytesWritten - socketBytesBefore);
      const deliveredBytes = Math.min(part.bytes, flushedByResponse, socketDelta);
      if (deliveredBytes < part.bytes) {
        // Aborted download never deletes the part: the receiver keeps it until explicit `parcel.release`.
        wireLogger.info('[wire:parcels] download interrupted', {
          dropId: drop.id,
          index,
          sentBytes: deliveredBytes,
          expectedBytes: part.bytes,
          reason: String(error).slice(0, 200),
        });
      }
      source.destroy();
      if (!response.destroyed) response.destroy();
    }
  };

  const server = createServer((request, response) => {
    const parsedUrl = new URL(
      request.url ?? '/',
      `http://${request.headers.host ?? '127.0.0.1'}`,
    );
    const segments = parsedUrl.pathname.split('/');
    if (segments.length !== 4 || segments[1] !== 'parcels') {
      refuse(response, 404, 'unknown');
      return;
    }
    const verb: ParcelHttpVerb | undefined =
      request.method === 'PUT' || request.method === 'GET' ? request.method : undefined;
    if (verb === undefined) {
      refuse(response, 405, 'method-not-allowed', { allow: 'GET, PUT' });
      return;
    }
    const dropId = segments[2] ?? '';
    const indexSegment = segments[3] ?? '';
    const index = /^\d{1,7}$/.test(indexSegment) ? Number(indexSegment) : -1;
    const verification = store.verify(
      verb,
      dropId,
      index,
      parsedUrl.searchParams.get('until') ?? '',
      parsedUrl.searchParams.get('sig') ?? '',
    );
    if (!verification.ok) {
      refuse(response, verification.status, verification.reason);
      return;
    }
    if (verb === 'PUT') {
      void receivePart(request, response, verification.drop, index, verification.part);
      return;
    }
    void sendPart(response, verification.drop, index, verification.part);
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(options.port, options.host, resolve);
  });
  const address = server.address();
  if (address === null || typeof address === 'string') {
    throw new Error('parcel HTTP ingress has no TCP port');
  }
  const formattedHost = options.host.includes(':') ? `[${options.host}]` : options.host;
  const url = `http://${formattedHost}:${address.port}`;

  return {
    url,
    port: address.port,
    activeUploads: () => activeUploads,
    async stop(): Promise<void> {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
