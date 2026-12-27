/** Process input and output shared by the CLI commands. */

import { MAX_STDIN_BYTES } from '../../../contracts/src/protocol/bounds.ts';

export type CliExitKind = 'refused' | 'failed';

/**
 * Terminates a CLI command without calling `process.exit()` directly, so the central dispatcher
 * prints the exact message, records a classified step (`refused` vs `failed` with a code), and
 * lets buffered output drain before exiting.
 */
export class CliExitError extends Error {
  constructor(
    message: string,
    readonly code: string,
    readonly kind: CliExitKind = 'refused',
    readonly exitCode = 1,
  ) {
    super(message);
    this.name = 'CliExitError';
  }
}

/** One rendering of "no", shared by every command, so a refusal reads the same everywhere. */
export function fail(
  message: string,
  code = 'INVALID_ARGUMENTS',
  kind: CliExitKind = 'refused',
): never {
  throw new CliExitError(message, code, kind, 1);
}

/** Stdin above a command's own ceiling; the command decides how to refuse it. */
export class StdinLimitError extends Error {}

/** All of stdin as bytes, never more than `limit`: a pipe cannot grow the process without bound. */
export async function readStdinBytes(limit: number): Promise<Buffer> {
  const chunks: Uint8Array[] = [];
  let bytes = 0;
  for await (const chunk of Bun.stdin.stream()) {
    bytes += chunk.byteLength;
    if (bytes > limit) throw new StdinLimitError(`stdin exceeds the ${limit} byte limit`);
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

/** Stop reading at the operation's byte ceiling, before building a request or opening the door. */
export async function readAllStdin(
  limit = MAX_STDIN_BYTES,
  refusal = `stdin exceeds the ${limit} byte wire limit`,
): Promise<string> {
  try {
    const text = new TextDecoder().decode(await readStdinBytes(limit));
    // A replacement character for malformed UTF-8 can be larger than the original bytes.
    if (Buffer.byteLength(text) > limit) fail(refusal);
    return text;
  } catch (error) {
    if (error instanceof StdinLimitError) fail(refusal);
    throw error;
  }
}

/**
 * Write to stdout and wait for it.
 *
 * `process.stdout.write` into a pipe is asynchronous, and ending the process with `process.exit()`
 * cuts the tail at exactly the pipe buffer, 65536 bytes, with exit code zero and an empty stderr.
 * The data is lost silently: a consumer receives truncated JSON and cannot tell it from a complete
 * one. A redirect to a file delivers everything, which hides the defect from checks that go through `>`.
 */
export function out(text: string | Uint8Array): Promise<number> {
  return Bun.write(Bun.stdout, text);
}
