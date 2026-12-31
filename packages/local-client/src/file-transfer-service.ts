import { createHash } from 'node:crypto';
import { mkdir, readdir, readFile, stat, unlink } from 'node:fs/promises';
import { join } from 'node:path';
import {
  createChunkSpool,
  createManagedFileBoundary,
  type ManagedFileBoundary,
  writeFileAtomicSync,
} from 'stitchkit/files';
import { createBoundedLogger, repeatLimited } from 'stitchkit/observability';
import { AppError } from 'stitchkit/server';
import { z } from 'zod';
import { MAX_STREAM_TOTAL_BYTES } from '../../contracts/src/protocol/bounds.ts';
import {
  FILE_TRANSFER_DEFAULT_CHUNK_BYTES,
  FILE_TRANSFER_DEFAULT_STALE_MS,
  FILE_TRANSFER_MAX_CHUNK_BYTES,
  type FileUploadFinalizeInput,
  FileUploadFinalizeInputSchema,
  type FileUploadFinalizeOutput,
  FileUploadFinalizeOutputSchema,
  type FileUploadInitInput,
  FileUploadInitInputSchema,
  type FileUploadInitOutput,
  type FileUploadPartInput,
  FileUploadPartInputSchema,
  type FileUploadPartOutput,
} from '../../contracts/src/service/file-transfer.ts';
import {
  createFileStreamResponse,
  type FileStreamSource,
} from './file-stream-response.ts';
import type { ServiceCaller } from './ingress.ts';

export { createFileStreamResponse, type FileStreamSource };

export interface CommittedFileUpload {
  readonly uploadId: string;
  readonly path: string;
  readonly bytes: number;
  readonly sha256: string;
  readonly contentType?: string;
  readonly filename?: string;
  readonly metadata?: Record<string, unknown>;
}

export class FileUploadRejection extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    options?: { cause?: unknown },
  ) {
    super(message, options);
    this.name = 'FileUploadRejection';
  }
}

const UploadMetaSchema = z.strictObject({
  contentType: z.string().min(1).max(256).optional(),
  filename: z.string().min(1).max(512).optional(),
  metadata: z.record(z.string(), z.unknown()).optional(),
});

const FinishedReceiptSchema = z.strictObject({
  finishedAt: z.number().int().min(0),
  output: FileUploadFinalizeOutputSchema,
});

function ownerOf(caller: Pick<ServiceCaller, 'caller' | 'device'>): string {
  return `${caller.device ? 'device' : 'node'}:${caller.caller}`;
}

function receiptKey(owner: string, uploadId: string): string {
  return createHash('sha256').update(owner).update('\x00').update(uploadId).digest('hex');
}

function mapSpoolError(error: unknown): never {
  if (error instanceof FileUploadRejection) throw error;
  if (error instanceof AppError) {
    throw new FileUploadRejection(error.status, error.code, error.message, {
      cause: error,
    });
  }
  throw error;
}

function isNotFoundError(error: unknown): boolean {
  return (
    typeof error === 'object' &&
    error !== null &&
    'code' in error &&
    error.code === 'ENOENT'
  );
}

/**
 * Service-side receiver built directly on StitchKit's `createChunkSpool` and
 * `createManagedFileBoundary`. Handles owner-scoped idempotent part storage, concurrent duplicate
 * parts, per-upload serialized `finalize` (preventing double `onCommit`), scheduled stale-upload
 * sweeping across restarts, rollback on `onCommit` failure without discarding the spool, and
 * persistent completion receipts so a repeated `init`/`finalize` after a lost response returns
 * `{ status: 'finished', finished }` cleanly.
 *
 * Note: if the service crashes after `onCommit` succeeds but before the durable completion receipt
 * is written, a caller retry with the same `uploadId` may call `onCommit` again; `onCommit` must
 * therefore recognize `upload.uploadId` idempotently.
 */
export function createFileUploadReceiver(options: {
  readonly stagingDir: string;
  readonly destinationDir?: string;
  readonly maxBytes: number;
  readonly chunkBytes?: number;
  readonly staleAfterMs?: number;
  readonly sweepIntervalMs?: number;
  readonly onSweepError?: (error: unknown) => void;
  readonly onCommit?: (
    upload: CommittedFileUpload,
    caller: ServiceCaller,
  ) => unknown | Promise<unknown>;
}) {
  const maxBytes = Math.min(MAX_STREAM_TOTAL_BYTES, Math.max(1, options.maxBytes));
  const chunkBytes = Math.min(
    FILE_TRANSFER_MAX_CHUNK_BYTES,
    Math.max(1024, options.chunkBytes ?? FILE_TRANSFER_DEFAULT_CHUNK_BYTES),
  );
  const staleAfterMs = Math.max(
    0,
    options.staleAfterMs ?? FILE_TRANSFER_DEFAULT_STALE_MS,
  );
  const spoolDir = join(options.stagingDir, 'spool');
  const finishedDir = join(options.stagingDir, 'finished');
  const destinationDir = options.destinationDir ?? join(options.stagingDir, 'committed');

  const spool = createChunkSpool({
    directory: spoolDir,
    chunkBytes,
    maxFileBytes: maxBytes,
    meta: UploadMetaSchema,
    staleAfterMs,
  });

  // Lazily initialize the managed file boundary on first commit so an uncreatable destination
  // directory never triggers an unhandled rejection on receiver construction and fails the
  // invoking `handleFinalize` call cleanly (while recovering if the directory is fixed later).
  let boundaryPromise: Promise<ManagedFileBoundary> | null = null;
  const getBoundary = (): Promise<ManagedFileBoundary> => {
    if (boundaryPromise === null) {
      const pending = (async () => {
        if (options.destinationDir === undefined) {
          await mkdir(options.stagingDir, { recursive: true, mode: 0o700 });
        }
        return createManagedFileBoundary({
          root: destinationDir,
          createRoot: true,
          maxWriteBytes: maxBytes,
        });
      })();
      boundaryPromise = pending.catch((error: unknown) => {
        if (boundaryPromise === pending) boundaryPromise = null;
        throw error;
      });
    }
    return boundaryPromise;
  };

  /**
   * Serializes concurrent `handleFinalize` calls for the same `(owner, uploadId)` so a client
   * retry after a 30s RPC timeout never runs `onCommit` twice or unlinks an already committed file.
   */
  const inFlightFinalizes = new Map<
    string,
    { readonly sha256: string; readonly promise: Promise<FileUploadFinalizeOutput> }
  >();

  const readFinishedReceipt = async (
    owner: string,
    uploadId: string,
  ): Promise<FileUploadFinalizeOutput | null> => {
    const receiptPath = join(finishedDir, `${receiptKey(owner, uploadId)}.json`);
    let rawText: string;
    try {
      rawText = await readFile(receiptPath, 'utf8');
    } catch (error) {
      if (isNotFoundError(error)) return null;
      throw new FileUploadRejection(
        500,
        'UPLOAD_RECEIPT_UNREADABLE',
        `completed upload receipt could not be read: ${error instanceof Error ? error.message : String(error)}`,
        { cause: error },
      );
    }
    try {
      const raw: unknown = JSON.parse(rawText);
      return FinishedReceiptSchema.parse(raw).output;
    } catch (error) {
      throw new FileUploadRejection(
        500,
        'UPLOAD_RECEIPT_CORRUPT',
        'completed upload receipt is corrupted; refusing to re-accept upload',
        { cause: error },
      );
    }
  };

  const writeFinishedReceipt = async (
    owner: string,
    uploadId: string,
    output: FileUploadFinalizeOutput,
  ): Promise<void> => {
    await mkdir(finishedDir, { recursive: true, mode: 0o700 });
    const receiptPath = join(finishedDir, `${receiptKey(owner, uploadId)}.json`);
    writeFileAtomicSync(
      receiptPath,
      `${JSON.stringify({ finishedAt: Date.now(), output })}\n`,
      { mode: 0o600 },
    );
  };

  const sweep = async (): Promise<number> => {
    const removedSpools = await spool.sweep();
    const cutoff = Date.now() - staleAfterMs;
    const files = await readdir(finishedDir).catch((): string[] => []);
    for (const file of files) {
      if (!file.endsWith('.json')) continue;
      const fullPath = join(finishedDir, file);
      const info = await stat(fullPath).catch(() => null);
      if (info !== null && info.mtimeMs < cutoff) {
        await unlink(fullPath).catch(() => {
          // Concurrent sweep or finalize may have already removed the expired receipt.
        });
      }
    }
    return removedSpools;
  };

  const defaultSweepLogger = createBoundedLogger({
    sink: repeatLimited({
      info: (message, data) => console.error(message, data),
      warn: (message, data) => console.error(message, data),
      error: (message, data) => console.error(message, data),
      debug: (message, data) => console.error(message, data),
    }),
  });
  const sweepIntervalMs =
    options.sweepIntervalMs ??
    Math.min(60_000, Math.max(1_000, Math.floor(Math.max(staleAfterMs, 2_000) / 2)));
  const sweepTimer = setInterval(() => {
    void sweep().catch((error: unknown) => {
      if (options.onSweepError !== undefined) {
        options.onSweepError(error);
      } else {
        defaultSweepLogger.warn('[wire] file upload sweep failed', {
          stagingDir: options.stagingDir,
          error: error instanceof Error ? error.message : String(error),
        });
      }
    });
  }, sweepIntervalMs);
  sweepTimer.unref?.();

  const executeFinalize = async (
    input: FileUploadFinalizeInput,
    caller: ServiceCaller,
    owner: string,
    key: string,
  ): Promise<FileUploadFinalizeOutput> => {
    const alreadyFinished = await readFinishedReceipt(owner, input.uploadId);
    if (alreadyFinished !== null) return alreadyFinished;

    let assembly: Awaited<ReturnType<typeof spool.assemble>>;
    try {
      assembly = await spool.assemble({ owner, uploadId: input.uploadId });
    } catch (error) {
      mapSpoolError(error);
    }

    const boundary = await getBoundary();
    const targetName = `${key}.bin`;
    const finalPath = join(destinationDir, targetName);
    const hasher = createHash('sha256');
    let streamedBytes = 0;
    const reader = assembly.stream().getReader();

    const verifiedStream = new ReadableStream<Uint8Array>({
      async pull(controller) {
        try {
          const step = await reader.read();
          if (step.done) {
            const actualSha256 = hasher.digest('hex');
            if (streamedBytes !== assembly.totalBytes || actualSha256 !== input.sha256) {
              throw new FileUploadRejection(
                400,
                'UPLOAD_INVALID',
                'assembled file size or sha256 digest mismatch',
              );
            }
            controller.close();
            return;
          }
          hasher.update(step.value);
          streamedBytes += step.value.byteLength;
          controller.enqueue(step.value);
        } catch (error) {
          await reader.cancel().catch(() => {
            // Ignore secondary reader cancel failure; original stream error propagates.
          });
          controller.error(error);
        }
      },
      async cancel() {
        await reader.cancel().catch(() => {
          // Reader may already be closed when downstream cancels.
        });
      },
    });

    try {
      await boundary.write(targetName, verifiedStream, {
        replace: true,
        maxBytes,
      });
    } catch (error) {
      if (error instanceof FileUploadRejection) throw error;
      if (error instanceof Error && error.cause instanceof FileUploadRejection)
        throw error.cause;
      throw error;
    }

    const committed: CommittedFileUpload = {
      uploadId: input.uploadId,
      path: finalPath,
      bytes: assembly.totalBytes,
      sha256: input.sha256,
      ...(assembly.meta.contentType === undefined
        ? {}
        : { contentType: assembly.meta.contentType }),
      ...(assembly.meta.filename === undefined
        ? {}
        : { filename: assembly.meta.filename }),
      ...(assembly.meta.metadata === undefined
        ? {}
        : { metadata: assembly.meta.metadata }),
    };

    let result: unknown;
    try {
      result =
        options.onCommit === undefined
          ? undefined
          : await options.onCommit(committed, caller);
    } catch (error) {
      // Roll back the published file and keep the spool intact so the caller can retry finalize
      // cleanly without leaving an orphaned `.bin` or hitting a spurious 404.
      await unlink(finalPath).catch(() => {
        // Rollback cleanup is best-effort; original onCommit failure is rethrown.
      });
      throw error;
    }

    const output: FileUploadFinalizeOutput = {
      uploadId: input.uploadId,
      bytes: assembly.totalBytes,
      sha256: input.sha256,
      ...(result === undefined ? {} : { result }),
    };
    await writeFinishedReceipt(owner, input.uploadId, output);
    await spool.discard({ owner, uploadId: input.uploadId });
    return output;
  };

  return {
    async handleInit(
      rawInput: FileUploadInitInput,
      caller: ServiceCaller,
    ): Promise<FileUploadInitOutput> {
      const input = FileUploadInitInputSchema.parse(rawInput);
      const owner = ownerOf(caller);
      const key = receiptKey(owner, input.uploadId);
      const running = inFlightFinalizes.get(key);
      if (running !== undefined) {
        try {
          const finished = await running.promise;
          return { status: 'finished', finished };
        } catch {
          // The in-flight finalize failed; fall through to re-open the spool cleanly.
        }
      }
      const alreadyFinished = await readFinishedReceipt(owner, input.uploadId);
      if (alreadyFinished !== null) {
        return { status: 'finished', finished: alreadyFinished };
      }
      if (input.chunkBytes !== chunkBytes) {
        throw new FileUploadRejection(
          400,
          'UPLOAD_INVALID',
          `expected chunkBytes=${chunkBytes}, received ${input.chunkBytes}`,
        );
      }
      const meta = {
        ...(input.contentType === undefined ? {} : { contentType: input.contentType }),
        ...(input.filename === undefined ? {} : { filename: input.filename }),
        ...(input.metadata === undefined ? {} : { metadata: input.metadata }),
      };
      try {
        const status = await spool.open({
          owner,
          uploadId: input.uploadId,
          totalBytes: input.totalBytes,
          chunkCount: input.chunkCount,
          meta,
        });
        return { status };
      } catch (error) {
        mapSpoolError(error);
      }
    },

    async handlePart(
      rawInput: FileUploadPartInput,
      caller: ServiceCaller,
    ): Promise<FileUploadPartOutput> {
      const input = FileUploadPartInputSchema.parse(rawInput);
      const bytes = Buffer.from(input.data, 'base64');
      if (bytes.byteLength !== input.bytes) {
        throw new FileUploadRejection(
          400,
          'UPLOAD_CHUNK_SIZE',
          `decoded part length ${bytes.byteLength} does not match declared ${input.bytes}`,
        );
      }
      const actualSha256 = createHash('sha256').update(bytes).digest('hex');
      if (actualSha256 !== input.sha256) {
        throw new FileUploadRejection(
          400,
          'UPLOAD_INVALID',
          'part sha256 digest mismatch',
        );
      }
      try {
        const status = await spool.put({
          owner: ownerOf(caller),
          uploadId: input.uploadId,
          index: input.index,
          bytes: new Blob([bytes]),
        });
        return { status };
      } catch (error) {
        mapSpoolError(error);
      }
    },

    async handleFinalize(
      rawInput: FileUploadFinalizeInput,
      caller: ServiceCaller,
    ): Promise<FileUploadFinalizeOutput> {
      const input = FileUploadFinalizeInputSchema.parse(rawInput);
      const owner = ownerOf(caller);
      const key = receiptKey(owner, input.uploadId);
      const running = inFlightFinalizes.get(key);
      if (running !== undefined) {
        if (running.sha256 !== input.sha256) {
          throw new FileUploadRejection(
            409,
            'UPLOAD_CONFLICT',
            'finalize is already in progress for this uploadId with a different sha256',
          );
        }
        return running.promise;
      }
      const promise = executeFinalize(input, caller, owner, key).finally(() => {
        if (inFlightFinalizes.get(key)?.promise === promise) {
          inFlightFinalizes.delete(key);
        }
      });
      inFlightFinalizes.set(key, { sha256: input.sha256, promise });
      return promise;
    },

    sweep,

    close(): void {
      clearInterval(sweepTimer);
    },
  };
}
