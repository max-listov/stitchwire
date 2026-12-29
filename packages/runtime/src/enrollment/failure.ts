import { ExclusiveLockError } from 'stitchkit/files';
import { errnoOf, findCause } from 'stitchkit/primitives';
import type {
  EnrollmentCode,
  EnrollmentFailure,
  EnrollmentPhase,
} from '../../../contracts/src/enrollment/result.ts';

/**
 * A refusal names what is wrong and keeps why. It does not name a phase: the same check runs in
 * several steps, and the step that was running is the one the operation reports.
 */
export class EnrollmentError extends Error {
  constructor(
    readonly code: EnrollmentCode,
    options?: ErrorOptions,
  ) {
    super(code, options);
  }
}

/**
 * An error whose `.code` is a closed uppercase code of enrollment's own, which `systemCodeOf` surfaces on
 * `EnrollmentFailure.systemCode` without the text underneath: a response body, a path or a parser's words.
 */
export function codedCause(code: string, cause?: unknown): Error {
  return Object.assign(new Error(code, cause === undefined ? undefined : { cause }), {
    code,
  });
}

/**
 * The code of the refusal underneath, wherever along the causes it was measured: the operating
 * system's (`EACCES`), the runtime's (`ERR_INVALID_URL`), the lock's (`LOCK_TIMEOUT`), a proof
 * check's (`PROOF_TIMEOUT`), or a tool the machine lacks (`SS_UNAVAILABLE`).
 */
export function systemCodeOf(error: unknown): string | null {
  const systemCode = (link: unknown) => {
    const code = errnoOf(link);
    return code !== undefined && /^[A-Z][A-Z0-9_]{0,63}$/.test(code) ? code : undefined;
  };
  return findCause(error, systemCode) ?? null;
}

function codeOf(error: unknown, systemCode: string | null): EnrollmentCode {
  if (error instanceof EnrollmentError) return error.code;
  if (error instanceof ExclusiveLockError) return 'busy';
  return systemCode === 'EACCES' || systemCode === 'EPERM'
    ? 'permission-denied'
    : 'io-failed';
}

export function failureOf(error: unknown, phase: EnrollmentPhase): EnrollmentFailure {
  const systemCode = systemCodeOf(error);
  return {
    code: codeOf(error, systemCode),
    phase,
    at: new Date().toISOString(),
    systemCode,
  };
}
