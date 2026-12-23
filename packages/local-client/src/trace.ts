import type { ServiceClientTrace } from '../../contracts/src/service/diagnostics.ts';

/**
 * Emits a service client trace without letting telemetry observer failures abort dispatch or
 * overwrite confirmed transport delivery and refusal verdicts.
 */
export function emitTrace(
  onTrace: ((trace: ServiceClientTrace) => void) | undefined,
  trace: ServiceClientTrace,
): void {
  if (!onTrace) return;
  try {
    const returned: unknown = onTrace(trace);
    if (
      (typeof returned === 'object' || typeof returned === 'function') &&
      returned !== null &&
      'then' in returned &&
      typeof returned.then === 'function'
    ) {
      // Absorb asynchronous observer rejections so an async callback cannot raise an unhandled rejection.
      void Promise.resolve(returned).then(undefined, () => {});
    }
  } catch {
    // Telemetry errors are intentionally isolated from transport delivery and refusal verdicts.
  }
}
