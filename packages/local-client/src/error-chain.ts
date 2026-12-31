import type { ClientErrorCode } from '../../contracts/src/door/client-error.ts';
import {
  isWireClientErrorLike,
  isWireServiceErrorLike,
  type WireClientErrorLike,
  type WireServiceErrorLike,
  walkErrorCause,
} from '../../contracts/src/failure-classification.ts';
import type { ServiceFailureCode } from '../../contracts/src/service/contracts.ts';
import { WireClientError } from './errors.ts';
import { WireServiceError } from './service.ts';

/**
 * Locate the outermost `WireServiceError` along the `.cause` chain, at most `maxDepth` links deep
 * (16 by default, the outermost error included). Matches both instances from this package copy and
 * structurally validated `WireServiceError` instances created by another copy or minor version of
 * `@stitchwire/client`.
 */
export function extractWireServiceError(
  error: unknown,
  maxDepth?: number,
): WireServiceError | WireServiceErrorLike | undefined {
  return walkErrorCause(
    error,
    (node) =>
      node instanceof WireServiceError
        ? node
        : isWireServiceErrorLike(node)
          ? node
          : undefined,
    maxDepth,
  );
}

/**
 * Locate the outermost `WireClientError` along the `.cause` chain, matching both this package copy
 * and structurally validated `WireClientError` instances from another copy or minor version.
 */
export function extractWireClientError(
  error: unknown,
  maxDepth?: number,
): WireClientError | WireClientErrorLike | undefined {
  return walkErrorCause(
    error,
    (node) =>
      node instanceof WireClientError
        ? node
        : isWireClientErrorLike(node)
          ? node
          : undefined,
    maxDepth,
  );
}

/**
 * A Wire failure code with the side that produced it. The two code spaces overlap (`timeout`,
 * `cancelled`, `unavailable`, `capacity`, ...): `service` is the remote service's or the route's
 * refusal (`WireServiceError`), `client` is this process's local failure (`WireClientError`).
 * Widened with `(string & {})` so newer SDK copies introducing additional codes remain representable.
 */
export type WireErrorCode =
  | { source: 'service'; code: ServiceFailureCode | (string & {}) }
  | { source: 'client'; code: ClientErrorCode | (string & {}) };

/**
 * The code and source of the nearest `WireServiceError` or `WireClientError` along the `.cause`
 * chain (outermost first), or `undefined` when the failure did not originate from Wire.
 */
export function wireErrorCode(
  error: unknown,
  maxDepth?: number,
): WireErrorCode | undefined {
  return walkErrorCause<WireErrorCode>(
    error,
    (node) =>
      node instanceof WireServiceError
        ? { source: 'service', code: node.outcome.code }
        : node instanceof WireClientError
          ? { source: 'client', code: node.code }
          : isWireServiceErrorLike(node)
            ? { source: 'service', code: node.outcome.code }
            : isWireClientErrorLike(node)
              ? { source: 'client', code: node.code }
              : undefined,
    maxDepth,
  );
}
