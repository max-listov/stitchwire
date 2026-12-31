import { createHash } from 'node:crypto';
import { type FileHandle, open, stat } from 'node:fs/promises';
import {
  encodeFileDataFrame,
  encodeFileHeaderFrame,
  encodeFileTrailerFrame,
  FILE_STREAM_BYTES_HEADER,
  type FileTransferHeader,
} from '../../contracts/src/service/file-transfer.ts';

const DEFAULT_STREAM_READ_BYTES = 64 * 1024;

export type FileStreamSource =
  | { readonly path: string }
  | { readonly stream: ReadableStream<Uint8Array> | AsyncIterable<Uint8Array> };

/**
 * Builds a streaming HTTP `Response` emitting `SWFT` v1 header, binary data frames and terminal
 * SHA-256 trailer in one pass without loading the file into memory.
 */
export async function createFileStreamResponse(
  source: FileStreamSource,
  header: FileTransferHeader = {},
  options: { readonly chunkBytes?: number; readonly signal?: AbortSignal } = {},
): Promise<Response> {
  const chunkBytes = Math.min(
    256 * 1024,
    Math.max(4096, options.chunkBytes ?? DEFAULT_STREAM_READ_BYTES),
  );
  let resolvedHeader = header;
  let fileHandle: FileHandle | null = null;
  if ('path' in source) {
    const info = await stat(source.path);
    if (!info.isFile())
      throw new Error(`file transfer source is not a regular file: ${source.path}`);
    fileHandle = await open(source.path, 'r');
    resolvedHeader = header.size === undefined ? { ...header, size: info.size } : header;
  }

  let iterator: AsyncIterator<Uint8Array> | null = null;
  if ('stream' in source) {
    const streamSource = source.stream;
    const iterable =
      'getReader' in streamSource
        ? (async function* () {
            const reader = streamSource.getReader();
            try {
              while (true) {
                const step = await reader.read();
                if (step.done) break;
                yield step.value;
              }
            } finally {
              reader.releaseLock();
            }
          })()
        : streamSource[Symbol.asyncIterator]();
    iterator = iterable;
  }

  const headerFrame = encodeFileHeaderFrame(resolvedHeader);
  let declaredStreamBytes: number | undefined;
  if (resolvedHeader.size !== undefined) {
    const minDataFrames =
      resolvedHeader.size === 0
        ? 0
        : 'path' in source
          ? Math.ceil(resolvedHeader.size / chunkBytes)
          : 1;
    const trailerLen = encodeFileTrailerFrame({
      bytes: resolvedHeader.size,
      sha256: '0'.repeat(64),
    }).byteLength;
    declaredStreamBytes =
      headerFrame.byteLength + resolvedHeader.size + minDataFrames * 5 + trailerLen;
  }

  const hasher = createHash('sha256');
  const readBuffer = fileHandle !== null ? Buffer.allocUnsafe(chunkBytes) : null;
  let totalBytes = 0;
  let sentHeader = false;
  let closed = false;

  const release = async (): Promise<void> => {
    if (closed) return;
    closed = true;
    await fileHandle?.close().catch(() => {
      // Best-effort close; stream is already terminating or cancelled.
    });
    fileHandle = null;
    await iterator?.return?.().catch(() => {
      // Best-effort source iterator release on teardown.
    });
    iterator = null;
  };

  const body = new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        try {
          if (options.signal?.aborted) {
            await release();
            controller.error(
              options.signal.reason ?? new Error('file stream response cancelled'),
            );
            return;
          }
          if (!sentHeader) {
            sentHeader = true;
            controller.enqueue(headerFrame);
            return;
          }
          if (fileHandle !== null && readBuffer !== null) {
            const { bytesRead } = await fileHandle.read(readBuffer, 0, chunkBytes, null);
            if (bytesRead === 0) {
              const trailer = encodeFileTrailerFrame({
                bytes: totalBytes,
                sha256: hasher.digest('hex'),
              });
              await release();
              controller.enqueue(trailer);
              controller.close();
              return;
            }
            const slice = readBuffer.subarray(0, bytesRead);
            hasher.update(slice);
            totalBytes += bytesRead;
            controller.enqueue(encodeFileDataFrame(slice));
            return;
          }
          if (iterator !== null) {
            while (true) {
              const step = await iterator.next();
              if (step.done) {
                const trailer = encodeFileTrailerFrame({
                  bytes: totalBytes,
                  sha256: hasher.digest('hex'),
                });
                await release();
                controller.enqueue(trailer);
                controller.close();
                return;
              }
              if (step.value.byteLength === 0) continue;
              hasher.update(step.value);
              totalBytes += step.value.byteLength;
              controller.enqueue(encodeFileDataFrame(step.value));
              return;
            }
          }
          controller.close();
        } catch (error) {
          await release();
          controller.error(error);
        }
      },
      async cancel() {
        await release();
      },
    },
    { highWaterMark: 1 },
  );

  return new Response(body, {
    status: 200,
    headers: {
      'content-type': 'application/octet-stream',
      ...(declaredStreamBytes === undefined
        ? {}
        : { [FILE_STREAM_BYTES_HEADER]: String(declaredStreamBytes) }),
    },
  });
}
