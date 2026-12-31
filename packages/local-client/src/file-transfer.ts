import { open, stat } from 'node:fs/promises';
import { basename } from 'node:path';
import { classifyWireFailure } from '../../contracts/src/failure-classification.ts';
import { serviceOperationTimeout } from '../../contracts/src/service/budgets.ts';
import {
  DEFAULT_FILE_TRANSFER_OPERATIONS,
  type FileTransferOperationNames,
} from '../../contracts/src/service/file-transfer.ts';
import type { ServiceDescriptor } from '../../contracts/src/service/policy-schema.ts';
import type { WireClient } from './client.ts';
import {
  downloadServiceFile,
  type FileDownloadResult,
  type FileTransferProgress,
} from './file-transfer-download.ts';
import {
  classifyThrown,
  type FileTransferErrorCode,
  fileTransferErrorFromClassification,
  WireFileTransferError,
} from './file-transfer-errors.ts';
import {
  CapacityNotDispatchedSignal,
  type FileUploadResult,
  runChunkedFileUpload,
} from './file-transfer-upload.ts';

export type {
  FileDownloadResult,
  FileTransferErrorCode,
  FileTransferProgress,
  FileUploadResult,
};
export { WireFileTransferError };

export interface FileTransferClientOptions {
  readonly to: string;
  readonly service: string;
  readonly revision?: string;
  /**
   * Optional service descriptor matching the target service; when provided, `downloadFile()` uses
   * the declared operation's stream `lifetimeMs` as its default `timeoutMs` (so services with a
   * custom shorter lifetime work with a pinned `revision` without passing `timeoutMs` on every call).
   */
  readonly descriptor?: ServiceDescriptor;
  /** Default `timeoutMs` for `downloadFile()` when omitted per call. */
  readonly downloadTimeoutMs?: number;
  readonly operations?: FileTransferOperationNames;
}

/**
 * High-level streaming download and chunked upload client built on StitchWire service streams and
 * StitchKit's `uploadInChunks` + `createManagedFileBoundary`. Streams bytes directly to/from disk
 * with SHA-256 verification and atomic publication, never buffering complete files in memory.
 */
export function createFileTransferClient(
  client: Pick<WireClient, 'stream' | 'invokeService'>,
  options: FileTransferClientOptions,
) {
  const operations = { ...DEFAULT_FILE_TRANSFER_OPERATIONS, ...options.operations };
  const revision = options.revision === undefined ? {} : { revision: options.revision };

  async function callUploadUnary<T>(
    operation: string,
    payload: unknown,
    schema: { parse: (value: unknown) => T },
    timeoutMs: number,
    bytesTransferred: number,
    signal?: AbortSignal,
    callOptions?: { readonly signalCapacityNotDispatched?: boolean },
  ): Promise<T> {
    let outcome: Awaited<ReturnType<typeof client.invokeService>>['outcome'];
    try {
      const response = await client.invokeService(
        {
          to: options.to,
          service: options.service,
          ...revision,
          operation,
          payload: JSON.stringify(payload),
          timeoutMs,
        },
        { signal },
      );
      outcome = response.outcome;
    } catch (error) {
      const verdict = classifyWireFailure(error);
      if (
        callOptions?.signalCapacityNotDispatched === true &&
        verdict !== undefined &&
        verdict.backpressure &&
        verdict.retry === 'safe'
      ) {
        throw new CapacityNotDispatchedSignal(
          error instanceof Error ? error.message : 'file upload refused by capacity',
          verdict.retryAfterMs,
        );
      }
      throw classifyThrown(error, bytesTransferred);
    }

    const verdict = classifyWireFailure(
      outcome.status === 'response' ? { ...outcome, delivery: 'received' } : outcome,
    );
    if (verdict !== undefined) {
      const detail =
        outcome.status === 'failure'
          ? (outcome.detail ?? `file upload failed (${outcome.code})`)
          : `service rejected ${operation} with HTTP ${outcome.httpStatus}`;
      if (
        callOptions?.signalCapacityNotDispatched === true &&
        verdict.backpressure &&
        verdict.retry === 'safe'
      ) {
        throw new CapacityNotDispatchedSignal(detail, verdict.retryAfterMs);
      }
      throw fileTransferErrorFromClassification(verdict, detail, bytesTransferred);
    }
    if (outcome.status !== 'response') {
      throw new WireFileTransferError(
        'unavailable',
        `file upload failed (${outcome.code})`,
        bytesTransferred,
      );
    }

    try {
      const parsed: unknown = JSON.parse(outcome.payload);
      return schema.parse(parsed);
    } catch (error) {
      throw new WireFileTransferError(
        'invalid-response',
        `service returned invalid response for ${operation}`,
        bytesTransferred,
        { cause: error },
      );
    }
  }

  return {
    downloadFile(input: {
      readonly request?: unknown;
      readonly destinationPath: string;
      readonly operation?: string;
      readonly maxBytes?: number;
      readonly timeoutMs?: number;
      readonly signal?: AbortSignal;
      readonly onProgress?: (progress: FileTransferProgress) => void;
    }): Promise<FileDownloadResult> {
      const operationId = input.operation ?? operations.download;
      const descriptorOperation = options.descriptor?.operations.find(
        (entry) => entry.id === operationId,
      );
      const defaultTimeoutMs =
        options.downloadTimeoutMs ??
        (descriptorOperation === undefined
          ? undefined
          : serviceOperationTimeout(descriptorOperation));
      return downloadServiceFile(
        client,
        {
          to: options.to,
          service: options.service,
          ...(options.revision === undefined ? {} : { revision: options.revision }),
          operation: operationId,
        },
        {
          ...input,
          ...(input.timeoutMs === undefined && defaultTimeoutMs !== undefined
            ? { timeoutMs: defaultTimeoutMs }
            : {}),
        },
      );
    },

    /**
     * Uploads a local file from disk to the remote service via StitchKit's `uploadInChunks`
     * (4 concurrent parts by default, adapting downward on `capacity (not-dispatched)`), streaming
     * bounded slices directly from disk with per-part and index-ordered whole-file SHA-256 checks.
     * Passing a stable `uploadId` resumes after a lost `finalize` answer via `init.finished`.
     */
    async uploadFile(input: {
      readonly sourcePath: string;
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
    }): Promise<FileUploadResult> {
      const fileStat = await stat(input.sourcePath);
      if (!fileStat.isFile()) {
        throw new WireFileTransferError(
          'invalid-request',
          `upload source must be a regular file: ${input.sourcePath}`,
          0,
        );
      }

      const handle = await open(input.sourcePath, 'r');
      return runChunkedFileUpload(
        callUploadUnary,
        operations,
        {
          size: fileStat.size,
          filename: basename(input.sourcePath),
          readRange: async (start, length, index) => {
            const buffer = Buffer.allocUnsafe(length);
            let filled = 0;
            while (filled < length) {
              const { bytesRead } = await handle.read(
                buffer,
                filled,
                length - filled,
                start + filled,
              );
              if (bytesRead === 0) {
                throw new WireFileTransferError(
                  'truncated',
                  `source file shortened while reading part ${index}`,
                  start + filled,
                );
              }
              filled += bytesRead;
            }
            return buffer;
          },
          close: () => handle.close(),
        },
        input,
      );
    },
  };
}
