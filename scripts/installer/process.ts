import { type accessSync, constants as fsConstants, type lstatSync } from 'node:fs';
import { InstallerAbortError, InstallerError } from './cli.ts';
import { processEnv } from './env.ts';

/** Best-effort probe of an existing installed binary; bounded so a hung binary never stalls setup. */
const EXISTING_VERSION_TIMEOUT_MS = 10_000;
/** Mandatory `--version` check of the newly staged binary before replacing any installed files. */
const STAGED_VERSION_TIMEOUT_MS = 15_000;
/** Extracting a signed macOS `.app` `.tar.gz` archive into temporary staging. */
export const TAR_EXTRACT_TIMEOUT_MS = 60_000;
/** Running `codesign --verify --deep --strict` on the staged or installed macOS bundle. */
export const CODESIGN_VERIFY_TIMEOUT_MS = 30_000;
/** Extracting `StitchWireBuildFingerprint` from `Info.plist` via `plutil`. */
export const PLUTIL_TIMEOUT_MS = 10_000;
/** Copying the extracted `.app` bundle beside `$STITCHWIRE_APP_DIR` via `ditto`. */
export const DITTO_COPY_TIMEOUT_MS = 60_000;
/** Best-effort post-commit LaunchServices registration via `lsregister`. */
export const LSREGISTER_TIMEOUT_MS = 15_000;
/** Grace window after sending `SIGTERM` to a timed-out or aborted subprocess before escalating to `SIGKILL`. */
const CHILD_KILL_GRACE_MS = 2_000;
/** Default ceiling on captured stdout/stderr bytes per subprocess to prevent unbounded memory growth. */
const DEFAULT_MAX_OUTPUT_BYTES = 1 * 1024 * 1024;

export type ProcessRunOptions = {
  timeoutMs: number;
  signal?: AbortSignal;
  maxOutputBytes?: number;
  env?: Record<string, string | undefined>;
  cwd?: string;
};

export type ProcessResult = {
  exitCode: number | null;
  signalCode: string | null;
  stdout: string;
  stderr: string;
  timedOut: boolean;
  aborted: boolean;
};

export type ProcessRunner = (
  argv: readonly string[],
  options: ProcessRunOptions,
) => Promise<ProcessResult>;

async function readBoundedStream(
  stream: ReadableStream<Uint8Array> | number | undefined,
  maxBytes: number,
  abortSignal?: AbortSignal,
): Promise<string> {
  if (stream === undefined || typeof stream === 'number') return '';
  const reader = stream.getReader();
  const onAbort = (): void => {
    void reader.cancel().catch(() => undefined);
  };
  if (abortSignal !== undefined) {
    if (abortSignal.aborted) {
      onAbort();
    } else {
      abortSignal.addEventListener('abort', onAbort, { once: true });
    }
  }
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      if (abortSignal?.aborted) {
        await reader.cancel().catch(() => undefined);
        break;
      }
      const { done, value } = await reader.read();
      if (done) break;
      if (value.byteLength === 0) continue;
      if (total < maxBytes) {
        const remaining = maxBytes - total;
        const slice =
          value.byteLength <= remaining ? value : value.subarray(0, remaining);
        chunks.push(slice);
        total += slice.byteLength;
      }
      if (total >= maxBytes) {
        await reader.cancel().catch(() => undefined);
        break;
      }
    }
  } catch {
    // Stream closed early after child termination; return what was captured.
  } finally {
    abortSignal?.removeEventListener('abort', onAbort);
    reader.releaseLock();
  }
  const combined = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder('utf-8').decode(combined);
}

/**
 * Runs an external command asynchronously without blocking the event loop so `SIGINT`/`SIGTERM`
 * handlers fire immediately and terminate the active child before transactional rollback runs.
 */
export async function runProcess(
  argv: readonly string[],
  options: ProcessRunOptions,
): Promise<ProcessResult> {
  if (options.signal?.aborted) {
    throw new InstallerAbortError('interrupted before starting subprocess', {
      cause: options.signal.reason,
    });
  }
  const maxBytes = options.maxOutputBytes ?? DEFAULT_MAX_OUTPUT_BYTES;
  const child = Bun.spawn([...argv], {
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
    env: options.env ?? processEnv,
    cwd: options.cwd,
  });

  let timedOut = false;
  let aborted = false;
  let killEscalated = false;
  let killGraceTimer: ReturnType<typeof setTimeout> | null = null;

  const terminateChild = (): void => {
    if (killEscalated) return;
    killEscalated = true;
    try {
      child.kill('SIGTERM');
    } catch {
      // Child already exited.
    }
    killGraceTimer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch {
        // Child already exited.
      }
    }, CHILD_KILL_GRACE_MS);
  };

  const timeoutTimer = setTimeout(() => {
    timedOut = true;
    terminateChild();
  }, options.timeoutMs);

  const onAbort = (): void => {
    aborted = true;
    terminateChild();
  };
  options.signal?.addEventListener('abort', onAbort, { once: true });

  const streamAbort = new AbortController();
  const stdoutPromise = readBoundedStream(child.stdout, maxBytes, streamAbort.signal);
  const stderrPromise = readBoundedStream(child.stderr, maxBytes, streamAbort.signal);

  try {
    const exitCode = await child.exited;
    // If timed out or aborted, cancel stream readers immediately so a grandchild inheriting fds
    // cannot keep stdout/stderr open and hang completion.
    if (timedOut || aborted || options.signal?.aborted) {
      streamAbort.abort();
    }
    const [stdout, stderr] = await Promise.all([stdoutPromise, stderrPromise]);
    return {
      exitCode,
      signalCode: child.signalCode === null ? null : String(child.signalCode),
      stdout,
      stderr,
      timedOut,
      aborted: aborted || Boolean(options.signal?.aborted),
    };
  } finally {
    clearTimeout(timeoutTimer);
    if (killGraceTimer !== null) clearTimeout(killGraceTimer);
    options.signal?.removeEventListener('abort', onAbort);
  }
}

export function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw new InstallerAbortError('installation interrupted', { cause: signal.reason });
  }
}

/** Best-effort `--version` probe of an existing installed regular file (never opens FIFOs/symlinks). */
export async function probeExistingVersion(params: {
  binDest: string;
  bunExecPath: string;
  lstat: typeof lstatSync;
  access: typeof accessSync;
  runner: ProcessRunner;
  signal?: AbortSignal;
}): Promise<string | null> {
  const { binDest, bunExecPath, lstat, access, runner, signal } = params;
  let isRegular = false;
  try {
    isRegular = lstat(binDest).isFile();
  } catch {
    return null;
  }
  if (!isRegular) return null;
  try {
    access(binDest, fsConstants.R_OK);
  } catch {
    return null;
  }
  const probe = await runner([bunExecPath, '--no-install', binDest, '--version'], {
    timeoutMs: EXISTING_VERSION_TIMEOUT_MS,
    signal,
  });
  if (probe.aborted || signal?.aborted) {
    throw new InstallerAbortError('existing version probe interrupted');
  }
  if (probe.exitCode === 0 && !probe.timedOut) {
    const trimmed = probe.stdout.trim();
    if (trimmed.length > 0) return trimmed;
  }
  return null;
}

/** Verifies the newly staged binary answers `--version` with the exact manifest version. */
export async function verifyStagedBinaryVersion(params: {
  stagedBinPath: string;
  expectedVersion: string;
  bunExecPath: string;
  runner: ProcessRunner;
  signal?: AbortSignal;
}): Promise<void> {
  const { stagedBinPath, expectedVersion, bunExecPath, runner, signal } = params;
  const probe = await runner([bunExecPath, '--no-install', stagedBinPath, '--version'], {
    timeoutMs: STAGED_VERSION_TIMEOUT_MS,
    signal,
  });
  if (probe.aborted || signal?.aborted) {
    throw new InstallerAbortError('staged version check interrupted');
  }
  if (probe.timedOut) {
    throw new InstallerError(
      'the downloaded binary timed out reporting --version; existing installation untouched',
    );
  }
  const reported = probe.stdout.trim();
  if (probe.exitCode !== 0 || reported !== expectedVersion) {
    throw new InstallerError(
      `the downloaded binary reported '${reported}', expected '${expectedVersion}'; existing installation untouched`,
    );
  }
}
