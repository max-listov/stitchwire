import { findCause } from 'stitchkit/primitives';
import type { ClientErrorCode } from '../../contracts/src/door/client-error.ts';
import type { ServiceFailureCode } from '../../contracts/src/service/contracts.ts';
import { WireClientError } from './errors.ts';
import { WireServiceError } from './service.ts';

/**
 * Locate the outermost `WireServiceError` along the `.cause` chain, at most `maxDepth` links deep (16 by
 * default, the outermost error included). It is known by `instanceof`: an error made by a second copy of
 * this package elsewhere in the dependency tree is a different class and is not recognised.
 */
export function extractWireServiceError(
  error: unknown,
  maxDepth?: number,
): WireServiceError | undefined {
  return findCause(
    error,
    (node) => (node instanceof WireServiceError ? node : undefined),
    { maxDepth },
  );
}

/** Locate the outermost `WireClientError` along the `.cause` chain. */
export function extractWireClientError(
  error: unknown,
  maxDepth?: number,
): WireClientError | undefined {
  return findCause(
    error,
    (node) => (node instanceof WireClientError ? node : undefined),
    { maxDepth },
  );
}

/**
 * A Wire failure code with the side that produced it. The two code spaces overlap (`timeout`,
 * `cancelled`, `unavailable`, `capacity`, ...): `service` is the remote service's or the route's
 * refusal (`WireServiceError`), `client` is this process's local failure (`WireClientError`).
 */
export type WireErrorCode =
  | { source: 'service'; code: ServiceFailureCode }
  | { source: 'client'; code: ClientErrorCode };

/**
 * The code and source of the nearest `WireServiceError` or `WireClientError` along the `.cause`
 * chain (outermost first), or `undefined` when the failure did not originate from Wire.
 */
export function wireErrorCode(
  error: unknown,
  maxDepth?: number,
): WireErrorCode | undefined {
  return findCause<WireErrorCode>(
    error,
    (node) =>
      node instanceof WireServiceError
        ? { source: 'service', code: node.outcome.code }
        : node instanceof WireClientError
          ? { source: 'client', code: node.code }
          : undefined,
    { maxDepth },
  );
}
