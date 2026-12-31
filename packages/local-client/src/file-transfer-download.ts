import { createHash } from 'node:crypto';
import { basename, dirname } from 'node:path';
import {
  MAX_STREAM_TIMEOUT_MS,
  MAX_STREAM_TOTAL_BYTES,
} from '../../contracts/src/protocol/bounds.ts';
import { loadOnDemand } from '../../contracts/src/protocol/load-on-demand.ts';
import {
  FileFrameDecoder,
  type FileTransferHeader,
  type FileTransferTrailer,
} from '../../contracts/src/service/file-transfer.ts';
import type { WireClient } from './client.ts';
import {
  classifyStreamItemFailure,
  classifyThrown,
  WireFileTransferError,
} from './file-transfer-errors.ts';

// load-on-demand: file downloads are optional; loading stitchkit/files at client import adds ~21k objects to every consumer.
const loadStitchkitFiles = loadOnDemand(() => import('stitchkit/files'));

export interface FileTransferProgress {
  readonly bytesTransferred: number;
  readonly totalBytes: number | null;
}

export interface FileDownloadResult {
  readonly path: string;
  readonly bytes: number;
  readonly sha256: string;
  readonly contentType?: string;
  readonly filename?: string;
  readonly metadata?: Record<string, unknown>;
}

/**
 * Downloads a file from a remote service over a backpressured `SWFT` v1 service stream and writes
 * it through StitchKit's `createManagedFileBoundary().write()`. Fails the stream before closure on
 * any integrity mismatch, truncation, disconnect, cancellation or mid-flight grant revocation so no
 * partial or corrupted file is published.
 */
export async function downloadServiceFile(
  client: Pick<WireClient, 'stream'>,
  target: {
    readonly to: string;
    readonly service: string;
    readonly revision?: string;
    readonly operation: string;
  },
  input: {
    readonly request?: unknown;
    readonly destinationPath: string;
    readonly maxBytes?: number;
    readonly timeoutMs?: number;
    readonly signal?: AbortSignal;
    readonly onProgress?: (progress: FileTransferProgress) => void;
  },
): Promise<FileDownloadResult> {
  const maxBytes = input.maxBytes ?? MAX_STREAM_TOTAL_BYTES;
  const { createManagedFileBoundary } = await loadStitchkitFiles();
  const boundary = await createManagedFileBoundary({
    root: dirname(input.destinationPath),
    createRoot: true,
    maxWriteBytes: maxBytes,
  });

  const hasher = createHash('sha256');
  const decoder = new FileFrameDecoder();
  const state: {
    header: FileTransferHeader | null;
    trailer: FileTransferTrailer | null;
    receivedBytes: number;
    actualSha256: string;
  } = {
    header: null,
    trailer: null,
    receivedBytes: 0,
    actualSha256: '',
  };

  const feed = client.stream(
    {
      to: target.to,
      source: {
        kind: 'service',
        service: target.service,
        ...(target.revision === undefined ? {} : { revision: target.revision }),
        operation: target.operation,
        payload: JSON.stringify(input.request ?? {}),
      },
      // Default to the protocol stream lifetime ceiling (900 s) instead of the client's 30 s unary
      // default so multi-hundred-MiB downloads are not cut off mid-stream; the target service still
      // clamps the stream to its own declared `lifetimeMs`.
      timeoutMs: input.timeoutMs ?? MAX_STREAM_TIMEOUT_MS,
    },
    { signal: input.signal },
  );

  const verifiedStream = new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        try {
          while (true) {
            const next = await feed.next();
            if (next.done) {
              throw new WireFileTransferError(
                'truncated',
                'file download stream closed without completion frame',
                state.receivedBytes,
              );
            }
            const item = next.value;
            if (item.kind === 'chunk') {
              let frames: ReturnType<FileFrameDecoder['push']>;
              try {
                frames = decoder.push(item.data);
              } catch (error) {
                throw new WireFileTransferError(
                  'invalid-response',
                  error instanceof Error
                    ? error.message
                    : 'malformed file transfer frame',
                  state.receivedBytes,
                  { cause: error },
                );
              }
              let enqueued = false;
              for (const frame of frames) {
                if (frame.kind === 'header') {
                  state.header = frame.header;
                  if (state.header.size !== undefined && state.header.size > maxBytes) {
                    throw new WireFileTransferError(
                      'limit',
                      `declared file size ${state.header.size} exceeds limit ${maxBytes}`,
                      state.receivedBytes,
                    );
                  }
                } else if (frame.kind === 'data') {
                  if (state.receivedBytes + frame.bytes.byteLength > maxBytes) {
                    throw new WireFileTransferError(
                      'limit',
                      `downloaded bytes exceed limit ${maxBytes}`,
                      state.receivedBytes,
                    );
                  }
                  hasher.update(frame.bytes);
                  state.receivedBytes += frame.bytes.byteLength;
                  controller.enqueue(frame.bytes);
                  enqueued = true;
                  input.onProgress?.({
                    bytesTransferred: state.receivedBytes,
                    totalBytes: state.header?.size ?? null,
                  });
                } else {
                  state.trailer = frame.trailer;
                }
              }
              if (enqueued) return;
              continue;
            }
            if (item.kind === 'end' && item.frame.reason === 'completed') {
              try {
                decoder.finish();
              } catch (error) {
                throw new WireFileTransferError(
                  'truncated',
                  error instanceof Error ? error.message : 'missing integrity trailer',
                  state.receivedBytes,
                  { cause: error },
                );
              }
              if (state.header === null || state.trailer === null) {
                throw new WireFileTransferError(
                  'truncated',
                  'file download missing header or integrity trailer',
                  state.receivedBytes,
                );
              }
              state.actualSha256 = hasher.digest('hex');
              if (
                state.receivedBytes !== state.trailer.bytes ||
                (state.header.size !== undefined &&
                  state.receivedBytes !== state.header.size) ||
                state.actualSha256 !== state.trailer.sha256
              ) {
                throw new WireFileTransferError(
                  'integrity-mismatch',
                  `file integrity check failed (bytes ${state.receivedBytes}/${state.trailer.bytes}, sha256 mismatch)`,
                  state.receivedBytes,
                );
              }
              controller.close();
              return;
            }
            throw classifyStreamItemFailure(item, state.receivedBytes);
          }
        } catch (error) {
          feed.close();
          controller.error(classifyThrown(error, state.receivedBytes));
        }
      },
      cancel() {
        feed.close();
      },
    },
    { highWaterMark: 1 },
  );

  try {
    await boundary.write(basename(input.destinationPath), verifiedStream, {
      replace: true,
      maxBytes,
      signal: input.signal,
    });
    return {
      path: input.destinationPath,
      bytes: state.receivedBytes,
      sha256: state.actualSha256,
      ...(state.header?.contentType === undefined
        ? {}
        : { contentType: state.header.contentType }),
      ...(state.header?.filename === undefined
        ? {}
        : { filename: state.header.filename }),
      ...(state.header?.metadata === undefined
        ? {}
        : { metadata: state.header.metadata }),
    };
  } catch (error) {
    feed.close();
    if (input.signal?.aborted) {
      throw new WireFileTransferError(
        'cancelled',
        'file download was cancelled',
        state.receivedBytes,
        { cause: error },
      );
    }
    throw classifyThrown(error, state.receivedBytes);
  }
}
