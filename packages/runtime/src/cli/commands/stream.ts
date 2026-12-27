import { MAX_STREAM_TIMEOUT_MS } from '../../../../contracts/src/protocol/bounds.ts';
import { localClient } from '../door.ts';
import { fail, out, readAllStdin } from '../io.ts';
import { refusalLine } from '../render.ts';
import { type CliStepRecorder, classifyWireFailure } from '../step-outcome.ts';

/** Matches `LocalProfileStreamRequestSchema.timeoutMs` floor for profile streams. */
const MIN_STREAM_TIMEOUT_MS = 1_000;
/** Matches `LocalProfileStreamRequestSchema.cursor` maximum length. */
const MAX_CURSOR_LENGTH = 512;
const UNSIGNED_INTEGER = /^\d+$/;
const USAGE =
  'usage: stitchwire stream <node> <profile> [--timeout ms] [--cursor <opaque>] [--stdin] [--json] [-- <args...>]';

export interface ParsedStreamArgs {
  target: string;
  profile: string;
  args: string[];
  stdin: boolean;
  json: boolean;
  cursor: string | null;
  timeoutMs: number | undefined;
}

export type StreamArgsResult =
  { ok: true; value: ParsedStreamArgs } | { ok: false; message: string };

function parseTimeoutValue(
  raw: string | undefined,
): { ok: true; value: number } | { ok: false; message: string } {
  if (raw === undefined || (raw.startsWith('-') && !/^-\d/.test(raw))) {
    return { ok: false, message: `missing value for '--timeout'\n${USAGE}` };
  }
  if (raw.startsWith('-') || !UNSIGNED_INTEGER.test(raw)) {
    return {
      ok: false,
      message: `invalid '--timeout' value '${raw}': expected an integer between ${MIN_STREAM_TIMEOUT_MS} and ${MAX_STREAM_TIMEOUT_MS}\n${USAGE}`,
    };
  }
  const value = Number(raw);
  if (
    !Number.isSafeInteger(value) ||
    value < MIN_STREAM_TIMEOUT_MS ||
    value > MAX_STREAM_TIMEOUT_MS
  ) {
    return {
      ok: false,
      message: `invalid '--timeout' value '${raw}': expected an integer between ${MIN_STREAM_TIMEOUT_MS} and ${MAX_STREAM_TIMEOUT_MS}\n${USAGE}`,
    };
  }
  return { ok: true, value };
}

function parseCursorValue(
  raw: string | undefined,
): { ok: true; value: string } | { ok: false; message: string } {
  // Reject `--*` tokens as cursor values: besides signalling a missing value, `--cursor --json`
  // would otherwise disagree with `cli/main.ts`, which inspects tokens before `--` for `--json`.
  if (raw === undefined || raw.startsWith('--')) {
    const detail = raw === undefined ? '' : ` (got option '${raw}')`;
    return { ok: false, message: `missing value for '--cursor'${detail}\n${USAGE}` };
  }
  if (raw.length < 1 || raw.length > MAX_CURSOR_LENGTH) {
    return {
      ok: false,
      message: `invalid '--cursor' value: expected 1..${MAX_CURSOR_LENGTH} characters\n${USAGE}`,
    };
  }
  return { ok: true, value: raw };
}

/**
 * Parse `stitchwire stream` argv (`argv[0]` is `'stream'`) in one pass before reading stdin or
 * opening the Unix door.
 *
 * Flags (`--timeout`, `--cursor`, `--stdin`, `--json`) may appear in any position before `--`
 * without shifting `<node>` or `<profile>`. Unknown options, inline assignments (`--flag=val`),
 * missing/invalid values, duplicates and unexpected positionals fail closed.
 */
export function parseStreamArgs(argv: string[]): StreamArgsResult {
  const rest = argv.slice(1);
  const sep = rest.indexOf('--');
  const head = sep < 0 ? rest : rest.slice(0, sep);
  const args = sep < 0 ? [] : rest.slice(sep + 1);

  let timeoutMs: number | undefined;
  let cursor: string | null = null;
  let stdin = false;
  let json = false;
  const positionals: string[] = [];

  for (let i = 0; i < head.length; i += 1) {
    const token = head[i];
    if (token === undefined) continue;
    if (token === '--timeout') {
      if (timeoutMs !== undefined)
        return { ok: false, message: `duplicate option '--timeout'\n${USAGE}` };
      const parsed = parseTimeoutValue(head[i + 1]);
      if (!parsed.ok) return parsed;
      timeoutMs = parsed.value;
      i += 1;
      continue;
    }
    if (token.startsWith('--timeout=')) {
      if (timeoutMs !== undefined)
        return { ok: false, message: `duplicate option '--timeout'\n${USAGE}` };
      return {
        ok: false,
        message: `unknown option '${token}' (use '--timeout <ms>')\n${USAGE}`,
      };
    }
    if (token === '--cursor') {
      if (cursor !== null)
        return { ok: false, message: `duplicate option '--cursor'\n${USAGE}` };
      const parsed = parseCursorValue(head[i + 1]);
      if (!parsed.ok) return parsed;
      cursor = parsed.value;
      i += 1;
      continue;
    }
    if (token.startsWith('--cursor=')) {
      if (cursor !== null)
        return { ok: false, message: `duplicate option '--cursor'\n${USAGE}` };
      return {
        ok: false,
        message: `unknown option '${token}' (use '--cursor <opaque>')\n${USAGE}`,
      };
    }
    if (token === '--stdin') {
      if (stdin) return { ok: false, message: `duplicate option '--stdin'\n${USAGE}` };
      stdin = true;
      continue;
    }
    if (token === '--json') {
      if (json) return { ok: false, message: `duplicate option '--json'\n${USAGE}` };
      json = true;
      continue;
    }
    if (token.startsWith('-')) {
      return { ok: false, message: `unknown option '${token}'\n${USAGE}` };
    }
    positionals.push(token);
  }

  const target = positionals[0];
  const profile = positionals[1];
  if (
    target === undefined ||
    profile === undefined ||
    target.length === 0 ||
    profile.length === 0
  ) {
    return { ok: false, message: USAGE };
  }
  if (positionals.length > 2) {
    return { ok: false, message: `unexpected argument '${positionals[2]}'\n${USAGE}` };
  }
  return {
    ok: true,
    value: { target, profile, args, stdin, json, cursor, timeoutMs },
  };
}

/** `stitchwire stream <node> <profile>`: read a declared stream profile of a node. */
export async function runStream(
  argv: string[],
  json: boolean,
  record?: CliStepRecorder,
): Promise<number> {
  // Parse and validate every CLI flag before reading stdin or opening the Unix door so an invalid
  // invocation with `--stdin` fails immediately instead of blocking on an open stdin pipe.
  const parsed = parseStreamArgs(argv);
  if (!parsed.ok) fail(parsed.message);
  const { target, profile, args, cursor, timeoutMs } = parsed.value;
  const emitJson = json || parsed.value.json;
  // The door accepts stdin and stream profiles declare it; `--stdin` hands it to a producer that
  // takes an opening request, the same flag `call` has.
  const stdin = parsed.value.stdin ? await readAllStdin() : null;
  let exitCode = 0;
  using wire = localClient();
  for await (const item of wire.stream({
    to: target,
    profile,
    args,
    stdin,
    cursor,
    ...(timeoutMs === undefined ? {} : { timeoutMs }),
  })) {
    if (emitJson) {
      await out(`${JSON.stringify(item.frame)}\n`);
    } else if (item.kind === 'chunk') {
      // stderr of the remote producer stays stderr here: a pipe must receive the payload only.
      if (item.frame.channel === 'stderr') process.stderr.write(item.data);
      else await out(item.data);
    } else if (item.kind === 'error') {
      console.error(`stream failed (${refusalLine(item.frame)})`);
    } else {
      console.error(
        `[wire] stream ended: ${item.frame.reason}${item.frame.cursor == null ? '' : ` (cursor ${item.frame.cursor})`}`,
      );
    }
    if (item.kind === 'error') {
      exitCode = 1;
      record?.(classifyWireFailure(item.frame));
    } else if (item.kind === 'end') {
      exitCode = item.frame.code;
      record?.(
        item.frame.code === 0
          ? { state: 'succeeded' }
          : { state: 'failed', code: 'REMOTE_EXIT_NONZERO' },
      );
    }
  }
  return exitCode;
}
