import {
  RegularFileError,
  readJsonFileSync,
  readRegularFileSync,
  writeFileAtomicSync,
} from 'stitchkit/files';
import type { z } from 'zod';
import { writePrivateText } from '../config/private-file.ts';
import { EnrollmentError } from './failure.ts';

/** The ceiling of one enrollment request or of a record enrollment itself writes, from a file or stdin. */
export const ENROLLMENT_REQUEST_BYTES = 1024 * 1024;

/**
 * A bounded record under a schema; the caller names the ceiling of the kind of file it reads, the
 * same one the agent applies to that file, so enrollment never refuses what the agent accepts. An
 * operating-system refusal keeps its own error (access denied, missing file); bytes that are not the
 * record are `state-invalid`, and none of them reach a result.
 */
export function readValue<T>(path: string, schema: z.ZodType<T>, maxBytes: number): T {
  try {
    return readJsonFileSync(path, schema, { limit: maxBytes });
  } catch (cause) {
    if (cause instanceof RegularFileError)
      throw new EnrollmentError('state-invalid', { cause });
    throw cause;
  }
}

export function writePrivate(path: string, value: unknown): void {
  writePrivateText(path, `${JSON.stringify(value, null, 2)}\n`);
}

/**
 * Read a file enrollment installed or reuses: a regular file (never through a symlink) whose exact
 * permission and special bits match `mode`, within `maxBytes`.
 */
export function readOwnedRegularFileSync(
  path: string,
  mode: number,
  maxBytes: number,
): Uint8Array {
  const expectedMode = mode & 0o7777;
  return readRegularFileSync(path, {
    limit: maxBytes,
    noFollow: true,
    accept: (info) => (info.mode & 0o7777) === expectedMode,
  });
}

/**
 * Create a file that must not replace another. Finding an existing regular file (never a symlink)
 * with identical bytes and exact permission bits (`mode`) already there is the same outcome, which
 * is what lets an interrupted installation resume; any other mode, file type or content is refused.
 */
export function writeOnce(path: string, bytes: Uint8Array, mode: number): void {
  writeFileAtomicSync(path, bytes, { mode, replace: false, idempotent: true });
}
