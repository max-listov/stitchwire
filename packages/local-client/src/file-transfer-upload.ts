import { createHash } from 'node:crypto';
import { loadOnDemand } from '../../contracts/src/protocol/load-on-demand.ts';
import { SERVICE_MAX_TIMEOUT_MS } from '../../contracts/src/service/contracts.ts';
import {
  FILE_TRANSFER_DEFAULT_CHUNK_BYTES,
  FILE_TRANSFER_MAX_CHUNK_BYTES,
  type FileTransferOperationNames,
  FileUploadFinalizeOutputSchema,
  FileUploadInitOutputSchema,
  FileUploadPartOutputSchema,
} from '../../contracts/src/service/file-transfer.ts';
import type { FileTransferProgress } from './file-transfer-download.ts';
import {
  classifyThrown,
  isRetryableFileTransferError,
  WireFileTransferError,
} from './file-transfer-errors.ts';

// load-on-demand: chunked file uploads are optional; loading root stitchkit at client import adds ~19.5k objects to every consumer.
const loadStitchkitUpload = loadOnDemand(() => import('stitchkit'));

/** Default number of upload chunks sent concurrently to keep high-RTT links saturated. */
const FILE_TRANSFER_DEFAULT_CONCURRENT_PARTS = 4;
/** Initial backoff (ms) when `capacity (not-dispatched)` persists even at concurrency 1. */
const FILE_TRANSFER_CAPACITY_BACKOFF_BASE_MS = 25;
/** Maximum backoff (ms) between retries while waiting for a saturated service slot. */
const FILE_TRANSFER_CAPACITY_BACKOFF_MAX_MS = 500;

export interface FileUploadResult {
  readonly uploadId: string;
  readonly bytes: number;
  readonly sha256: string;
  readonly result?: unknown;
}

/** Internal signal distinguishing a safe `capacity` + `not-dispatched` refusal from part failures. */
export class CapacityNotDispatchedSignal {
  constructor(
    readonly detail: string,
    readonly retryAfterMs: number | null,
  ) {}
}

interface AdaptivePartLease {
  readonly generation: number;
  release(): void;
}

/**
 * AIMD concurrency gate for parallel chunk uploads. Starts at `initialLimit` and halves its
 * active-slot ceiling once per generation whenever the service/broker refuses a part with
 * `capacity` (`delivery: 'not-dispatched'`), converging cleanly onto `maxInflight` (down to 1)
 * without consuming chunk retry budgets or slowing high-capacity services.
 */
function createAdaptivePartGate(initialLimit: number) {
  let limit = Math.max(1, initialLimit);
  let inFlight = 0;
  let generation = 0;
  const waiters: Array<{ resolve: () => void; reject: (error: unknown) => void }> = [];

  const pump = (): void => {
    while (inFlight < limit && waiters.length > 0) {
      const next = waiters.shift();
      if (next !== undefined) next.resolve();
    }
  };

  const acquire = async (signal?: AbortSignal): Promise<AdaptivePartLease> => {
    while (inFlight >= limit) {
      if (signal?.aborted) {
        throw signal.reason ?? new Error('upload aborted while waiting for part slot');
      }
      await new Promise<void>((resolve, reject) => {
        const entry = {
          resolve: () => {
            signal?.removeEventListener('abort', onAbort);
            resolve();
          },
          reject: (error: unknown) => {
            signal?.removeEventListener('abort', onAbort);
            reject(error);
          },
        };
        const onAbort = (): void => {
          const idx = waiters.indexOf(entry);
          if (idx >= 0) waiters.splice(idx, 1);
          reject(
            signal?.reason ?? new Error('upload aborted while waiting for part slot'),
          );
        };
        signal?.addEventListener('abort', onAbort, { once: true });
        waiters.push(entry);
      });
    }
    inFlight += 1;
    const leaseGeneration = generation;
    let released = false;
    return {
      generation: leaseGeneration,
      release: () => {
        if (released) return;
        released = true;
        inFlight -= 1;
        pump();
      },
    };
  };

  return {
    acquire,
    /** Halves the concurrency cap once per generation; returns whether the cap actually dropped. */
    onCapacity(observedGeneration: number): {
      readonly shrank: boolean;
      readonly limit: number;
    } {
      if (observedGeneration === generation && limit > 1) {
        limit = Math.max(1, Math.floor(limit / 2));
        generation += 1;
        return { shrank: true, limit };
      }
      return { shrank: false, limit };
    },
  };
}

function sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  if (signal?.aborted) {
    return Promise.reject(signal.reason ?? new Error('aborted during capacity backoff'));
  }
  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal?.reason ?? new Error('aborted during capacity backoff'));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    timer.unref?.();
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * Computes a whole-file SHA-256 digest strictly in chunk-index order (`0, 1, 2, ...`) even when
 * concurrent disk reads or chunk retries finish out of order.
 */
function createOrderedChunkHasher() {
  const hasher = createHash('sha256');
  const pending = new Map<number, Buffer>();
  let nextIndex = 0;

  return {
    record(index: number, bytes: Buffer): void {
      if (index < nextIndex || pending.has(index)) return;
      pending.set(index, bytes);
      while (true) {
        const ready = pending.get(nextIndex);
        if (ready === undefined) break;
        pending.delete(nextIndex);
        hasher.update(ready);
        nextIndex += 1;
      }
    },
    digest(expectedChunkCount: number): string {
      if (nextIndex !== expectedChunkCount || pending.size !== 0) {
        throw new Error(
          `ordered chunk hasher is incomplete (hashed ${nextIndex} of ${expectedChunkCount} chunks, ${pending.size} out-of-order pending)`,
        );
      }
      return hasher.digest('hex');
    },
  };
}

interface UploadChunkSource {
  readonly size: number;
  readonly filename: string;
  readRange(start: number, length: number, index: number): Promise<Buffer>;
  close?(): Promise<void>;
}

/**
 * Internal core used by `uploadFile` (and exercised directly by out-of-order read tests).
 */
export async function runChunkedFileUpload(
  callUploadUnary: <T>(
    operation: string,
    payload: unknown,
    schema: { parse: (value: unknown) => T },
    timeoutMs: number,
    bytesTransferred: number,
    signal?: AbortSignal,
    callOptions?: { readonly signalCapacityNotDispatched?: boolean },
  ) => Promise<T>,
  operations: Required<FileTransferOperationNames>,
  source: UploadChunkSource,
  input: {
    readonly uploadId?: string;
    readonly contentType?: string;
    readonly filename?: string;
    readonly metadata?: Record<string, unknown>;
    readonly chunkBytes?: number;
    readonly concurrentParts?: number;
    readonly retries?: number;
    readonly retryDelayMs?: number;
    readonly timeoutMs?: number;
    readonly signal?: AbortSignal;
    readonly onProgress?: (progress: FileTransferProgress) => void;
  },
): Promise<FileUploadResult> {
  const callTimeoutMs = Math.min(
    SERVICE_MAX_TIMEOUT_MS,
    input.timeoutMs ?? SERVICE_MAX_TIMEOUT_MS,
  );
  const chunkBytes = Math.min(
    FILE_TRANSFER_MAX_CHUNK_BYTES,
    Math.max(1024, input.chunkBytes ?? FILE_TRANSFER_DEFAULT_CHUNK_BYTES),
  );
  const concurrentParts = input.concurrentParts ?? FILE_TRANSFER_DEFAULT_CONCURRENT_PARTS;
  if (!Number.isSafeInteger(concurrentParts) || concurrentParts < 1) {
    throw new WireFileTransferError(
      'invalid-request',
      `concurrentParts must be a positive integer (received ${String(concurrentParts)})`,
      0,
    );
  }

  const orderedHasher = createOrderedChunkHasher();
  const expectedChunkCount = Math.ceil(source.size / chunkBytes);
  const partGate = createAdaptivePartGate(concurrentParts);
  let bytesSent = 0;

  try {
    const { uploadInChunks } = await loadStitchkitUpload();
    return await uploadInChunks<FileUploadResult, { start: number; end: number }>({
      file: {
        size: source.size,
        slice: (start, end) => ({ start, end }),
      },
      chunkBytes,
      concurrentParts,
      isRetryable: isRetryableFileTransferError,
      ...(input.uploadId === undefined ? {} : { uploadId: input.uploadId }),
      ...(input.retries === undefined ? {} : { retries: input.retries }),
      ...(input.retryDelayMs === undefined ? {} : { retryDelayMs: input.retryDelayMs }),
      ...(input.signal === undefined ? {} : { signal: input.signal }),
      onProgress: (progress) => {
        bytesSent = progress.sentBytes;
        input.onProgress?.({
          bytesTransferred: progress.sentBytes,
          totalBytes: progress.totalBytes,
        });
      },
      init: async (start, { signal }) => {
        const response = await callUploadUnary(
          operations.uploadInit,
          {
            uploadId: start.uploadId,
            totalBytes: start.totalBytes,
            chunkBytes: start.chunkBytes,
            chunkCount: start.chunkCount,
            ...(input.contentType === undefined
              ? {}
              : { contentType: input.contentType }),
            filename: input.filename ?? source.filename,
            ...(input.metadata === undefined ? {} : { metadata: input.metadata }),
          },
          FileUploadInitOutputSchema,
          callTimeoutMs,
          bytesSent,
          signal,
        );
        if (response.status === 'finished') {
          return { finished: response.finished };
        }
        return undefined;
      },
      chunk: async (part, { signal }) => {
        const length = part.bytes.end - part.bytes.start;
        const buffer = await source.readRange(part.bytes.start, length, part.index);
        orderedHasher.record(part.index, buffer);
        const partSha256 = createHash('sha256').update(buffer).digest('hex');
        const payload = {
          uploadId: part.uploadId,
          index: part.index,
          bytes: length,
          sha256: partSha256,
          data: buffer.toString('base64'),
        };
        // Finite ceiling for `capacity (not-dispatched)` waiting so a permanently saturated
        // service fails cleanly with `limit` rather than spinning forever.
        const capacityDeadline = Date.now() + callTimeoutMs;
        let floorRetries = 0;
        while (true) {
          const lease = await partGate.acquire(signal);
          try {
            await callUploadUnary(
              operations.uploadPart,
              payload,
              FileUploadPartOutputSchema,
              callTimeoutMs,
              bytesSent,
              signal,
              { signalCapacityNotDispatched: true },
            );
            return;
          } catch (error) {
            if (!(error instanceof CapacityNotDispatchedSignal)) {
              throw error;
            }
            lease.release();
            const { shrank, limit: nextLimit } = partGate.onCapacity(lease.generation);
            const remainingMs = capacityDeadline - Date.now();
            if (remainingMs <= 0) {
              throw new WireFileTransferError('limit', error.detail, bytesSent, {
                retryable: false,
              });
            }
            // When concurrency shrank (or another worker from the same burst already shrank it
            // above 1), re-entering `partGate.acquire()` naturally waits for the in-flight part(s)
            // to release a slot. Once already at concurrency 1, sleep with bounded backoff before
            // retrying so an externally saturated service is not hammered in a tight loop.
            if (!shrank && nextLimit === 1) {
              floorRetries += 1;
              const backoffMs =
                error.retryAfterMs !== null && error.retryAfterMs > 0
                  ? error.retryAfterMs
                  : Math.min(
                      FILE_TRANSFER_CAPACITY_BACKOFF_MAX_MS,
                      FILE_TRANSFER_CAPACITY_BACKOFF_BASE_MS *
                        2 ** Math.min(floorRetries - 1, 5),
                    );
              await sleepAbortable(Math.min(backoffMs, remainingMs), signal);
            } else if (error.retryAfterMs !== null && error.retryAfterMs > 0) {
              await sleepAbortable(Math.min(error.retryAfterMs, remainingMs), signal);
            }
          } finally {
            lease.release();
          }
        }
      },
      finalize: async ({ uploadId }, { signal }) => {
        let expectedSha256: string;
        try {
          expectedSha256 = orderedHasher.digest(expectedChunkCount);
        } catch (error) {
          throw new WireFileTransferError(
            'integrity-mismatch',
            error instanceof Error ? error.message : String(error),
            bytesSent,
            { cause: error },
          );
        }
        const committed = await callUploadUnary(
          operations.uploadFinalize,
          { uploadId, sha256: expectedSha256 },
          FileUploadFinalizeOutputSchema,
          callTimeoutMs,
          bytesSent,
          signal,
        );
        if (committed.bytes !== source.size || committed.sha256 !== expectedSha256) {
          throw new WireFileTransferError(
            'integrity-mismatch',
            'service finalize digest or byte count did not match uploaded file',
            bytesSent,
          );
        }
        return committed;
      },
    });
  } catch (error) {
    if (input.signal?.aborted) {
      throw new WireFileTransferError(
        'cancelled',
        'file upload was cancelled',
        bytesSent,
        { cause: error },
      );
    }
    throw classifyThrown(error, bytesSent);
  } finally {
    await source.close?.().catch(() => {
      // Best-effort source cleanup after upload finishes or fails.
    });
  }
}
