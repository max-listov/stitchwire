import {
  classifyWireFailure,
  type WireFailureClassification,
} from '../../contracts/src/failure-classification.ts';
import type { StreamItem } from './readers.ts';

/** Structural check for StitchKit's `ManagedFileError` so the client does not eagerly import `stitchkit/files`. */
function isManagedFileErrorLike(
  error: unknown,
): error is Error & { readonly code: string; readonly cause?: unknown } {
  return (
    error instanceof Error &&
    error.name === 'ManagedFileError' &&
    typeof Reflect.get(error, 'code') === 'string'
  );
}

export type FileTransferErrorCode =
  | 'denied'
  | 'disconnected'
  | 'integrity-mismatch'
  | 'truncated'
  | 'cancelled'
  | 'timeout'
  | 'limit'
  | 'invalid-response'
  | 'invalid-request'
  | 'unavailable';

export class WireFileTransferError extends Error {
  readonly retryable: boolean;

  constructor(
    readonly code: FileTransferErrorCode,
    message: string,
    readonly bytesTransferred: number,
    options?: { cause?: unknown; retryable?: boolean },
  ) {
    super(message, options);
    this.name = 'WireFileTransferError';
    this.retryable = options?.retryable ?? false;
  }
}

function mapClassificationToFileTransferCode(
  verdict: WireFailureClassification,
): FileTransferErrorCode {
  if (verdict.permanence === 'cancelled') return 'cancelled';
  if (
    verdict.code === 'denied' ||
    verdict.code === 'permission' ||
    verdict.code === 'http-401' ||
    verdict.code === 'http-403'
  ) {
    return 'denied';
  }
  if (verdict.code === 'timeout') return 'timeout';
  if (verdict.backpressure || verdict.code === 'limit' || verdict.code === 'http-413') {
    return 'limit';
  }
  if (
    verdict.code === 'invalid-request' ||
    verdict.code === 'http-400' ||
    verdict.code === 'http-404' ||
    verdict.code === 'http-409' ||
    verdict.code === 'http-422'
  ) {
    return 'invalid-request';
  }
  if (verdict.code === 'invalid-response') return 'invalid-response';
  if (
    verdict.code === 'offline' ||
    verdict.code === 'disconnect' ||
    verdict.code === 'transport' ||
    verdict.code === 'unexpected-eof' ||
    (verdict.source === 'client' && verdict.code === 'unavailable')
  ) {
    return 'disconnected';
  }
  return 'unavailable';
}

export function fileTransferErrorFromClassification(
  verdict: WireFailureClassification,
  detail: string,
  bytesTransferred: number,
  cause?: unknown,
): WireFileTransferError {
  return new WireFileTransferError(
    mapClassificationToFileTransferCode(verdict),
    detail,
    bytesTransferred,
    {
      ...(cause === undefined ? {} : { cause }),
      retryable: verdict.retry !== 'do-not-retry',
    },
  );
}

export function classifyStreamItemFailure(
  item: Exclude<StreamItem, { kind: 'chunk' }>,
  bytesTransferred: number,
): WireFileTransferError {
  const verdict = classifyWireFailure(item);
  if (item.kind === 'end') {
    const code: FileTransferErrorCode =
      item.frame.reason === 'cancelled'
        ? 'cancelled'
        : item.frame.reason === 'timeout'
          ? 'timeout'
          : item.frame.reason === 'disconnect'
            ? 'disconnected'
            : item.frame.reason === 'limit'
              ? 'limit'
              : 'truncated';
    return new WireFileTransferError(
      code,
      `file download ended prematurely (${item.frame.reason})`,
      bytesTransferred,
      { retryable: verdict !== undefined && verdict.retry !== 'do-not-retry' },
    );
  }
  const { frame } = item;
  const fallbackDetail =
    frame.detail || `file download failed (${frame.failure}/${frame.reason})`;
  if (verdict !== undefined) {
    const code =
      frame.refusal === 'request'
        ? 'invalid-request'
        : frame.reason === 'limit'
          ? 'limit'
          : frame.reason === 'disconnect'
            ? 'disconnected'
            : mapClassificationToFileTransferCode(verdict);
    return new WireFileTransferError(code, fallbackDetail, bytesTransferred, {
      retryable: verdict.retry !== 'do-not-retry',
    });
  }
  return new WireFileTransferError('unavailable', fallbackDetail, bytesTransferred);
}

/**
 * Retry predicate for StitchKit's `uploadInChunks({ isRetryable })`. Delegates retryability
 * directly to `classifyWireFailure` so transient Wire failures retry idempotent parts while policy
 * refusals, cancellations and permanent errors fail immediately.
 */
export function isRetryableFileTransferError(error: unknown): boolean {
  if (error instanceof WireFileTransferError) return error.retryable;
  const verdict = classifyWireFailure(error);
  return verdict !== undefined && verdict.retry !== 'do-not-retry';
}

export function classifyThrown(
  error: unknown,
  bytesTransferred: number,
): WireFileTransferError {
  if (error instanceof WireFileTransferError) return error;
  if (isManagedFileErrorLike(error)) {
    if (error.cause instanceof WireFileTransferError) return error.cause;
    return new WireFileTransferError(
      error.code === 'FILE_TOO_LARGE'
        ? 'limit'
        : error.code === 'FILE_INVALID_PATH' || error.code === 'FILE_OUTSIDE_ROOT'
          ? 'invalid-request'
          : 'unavailable',
      error.message,
      bytesTransferred,
      { cause: error },
    );
  }
  const verdict = classifyWireFailure(error);
  if (verdict !== undefined) {
    const detail = error instanceof Error ? error.message : String(error);
    return fileTransferErrorFromClassification(verdict, detail, bytesTransferred, error);
  }
  return new WireFileTransferError(
    'unavailable',
    error instanceof Error ? error.message : String(error),
    bytesTransferred,
    { cause: error },
  );
}
