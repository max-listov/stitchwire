import { expect, test } from 'bun:test';
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { isProcessRunning, NativeCommandError } from 'stitchkit/process';
import {
  DIAGNOSTIC_EXCERPT_CHARS,
  probeArtifactVersion,
} from '../scripts/artifact-version.ts';
import { DARWIN_ARCHITECTURES, nativeSidecar } from '../scripts/runtime-assets.ts';
import { version } from '../scripts/smoke/harness.ts';
import { instanceOf } from './narrow.ts';
import { untilGone } from './support.ts';

function writeExecutable(path: string, body: string, mode = 0o755): void {
  writeFileSync(path, body);
  chmodSync(path, mode);
}

function writeValidRuntime(path: string, reportedVersion: string): void {
  writeExecutable(path, `#!/bin/sh\nprintf '%s\\n' '${reportedVersion}'\n`);
  for (const arch of DARWIN_ARCHITECTURES) {
    writeFileSync(nativeSidecar(path, arch), `native ${reportedVersion} ${arch}`);
  }
}

function createStand() {
  const work = mkdtempSync(join(tmpdir(), 'stitchwire-version-probe-'));
  const inputs = join(work, 'inputs');
  mkdirSync(inputs);
  const candidate = join(inputs, 'stitchwire-candidate');
  const baseline = join(inputs, 'stitchwire-baseline');
  writeValidRuntime(candidate, '0.60.1');
  writeValidRuntime(baseline, '0.60.0');
  const cleanup = () => rmSync(work, { recursive: true, force: true });
  return { work, inputs, candidate, baseline, cleanup };
}

function readRecordedPid(pidFile: string): number {
  const raw = readFileSync(pidFile, 'utf8').trim();
  const pid = Number.parseInt(raw, 10);
  if (!Number.isInteger(pid) || pid <= 0) {
    throw new Error(
      `expected positive integer PID in ${pidFile}, got ${JSON.stringify(raw)}`,
    );
  }
  return pid;
}

function killIfAlive(pidFile: string): void {
  if (!existsSync(pidFile)) return;
  try {
    const pid = readRecordedPid(pidFile);
    if (isProcessRunning(pid)) process.kill(pid, 'SIGKILL');
  } catch {
    // Best-effort safety cleanup for synthetic test children.
  }
}

async function captureRejection(run: () => Promise<unknown>): Promise<Error> {
  try {
    await run();
  } catch (error) {
    if (error instanceof Error) return error;
    throw new Error(`expected Error rejection, got ${String(error)}`);
  }
  throw new Error('expected promise to reject, but it resolved');
}

function hangingScript(pidFile: string): string {
  // Shell builtins (`trap` and `printf`) record the PID immediately before blocking so the test
  // observes the exact started process without extra forks before PID registration.
  return `#!/bin/sh
trap '' TERM
printf '%s\\n' "$$" > ${JSON.stringify(pidFile)}
while :; do sleep 1; done
`;
}

function overflowingScript(pidFile: string): string {
  // `exec` keeps the recorded PID while streaming far beyond any output budget.
  return `#!/bin/sh
trap '' TERM
printf '%s\\n' "$$" > ${JSON.stringify(pidFile)}
exec yes 0123456789abcdef0123456789abcdef
`;
}

test('valid semver binary succeeds through probeArtifactVersion and the smoke harness', async () => {
  const stand = createStand();
  try {
    expect(await probeArtifactVersion(stand.candidate)).toBe('0.60.1');
    expect(await version(stand.candidate)).toBe('0.60.1');
  } finally {
    stand.cleanup();
  }
});

test('invalid version output fails with bounded diagnostic detail across both entry points', async () => {
  const stand = createStand();
  try {
    writeExecutable(stand.candidate, '#!/bin/sh\nprintf "not-a-semver-line\\n"\n');

    for (const run of [
      () => probeArtifactVersion(stand.candidate),
      () => version(stand.candidate),
    ]) {
      const error = await captureRejection(run);
      expect(error.message).toContain('stitchwire-candidate');
      expect(error.message).toContain('invalid version');
      expect(error.message).toContain('not-a-semver-line');
    }

    // Large invalid stdout stays under the 8 KiB output budget so the parser rejects it with a
    // capped tail excerpt rather than dumping kilobytes into operator errors.
    const body = `INVALID_HEAD_${'x'.repeat(4_800)}_INVALID_TAIL`;
    writeExecutable(
      stand.candidate,
      `#!/bin/sh\nprintf '%s\\n' '${body}'\nprintf 'stderr-note\\n' >&2\n`,
    );

    for (const run of [
      () => probeArtifactVersion(stand.candidate),
      () => version(stand.candidate),
    ]) {
      const error = await captureRejection(run);
      expect(error.message).toContain('stitchwire-candidate');
      expect(error.message).toContain('invalid version');
      expect(error.message).toContain('_INVALID_TAIL');
      expect(error.message).toContain('stderr-note');
      expect(error.message).not.toContain('INVALID_HEAD_');
      expect(error.message.length).toBeLessThanOrEqual(
        DIAGNOSTIC_EXCERPT_CHARS * 2 + 128,
      );
    }

    // Empty stdout with stderr detail still names `<empty>` and preserves the stderr excerpt.
    writeExecutable(
      stand.candidate,
      '#!/bin/sh\nprintf "silent-stdout-warning\\n" >&2\n',
    );
    const emptyError = await captureRejection(() => version(stand.candidate));
    expect(emptyError.message).toContain('stitchwire-candidate');
    expect(emptyError.message).toContain('<empty>');
    expect(emptyError.message).toContain('silent-stdout-warning');
  } finally {
    stand.cleanup();
  }
});

test('non-zero exit surfaces exit code and bounded tail stderr across both entry points', async () => {
  const stand = createStand();
  try {
    // 6,000 bytes stays inside the 8,192-byte output cap while vastly exceeding the 400-char
    // diagnostic excerpt cap so truncation and tail preservation are directly verified.
    const largeStderr = `STDERR_HEAD_${'e'.repeat(5_960)}_STDERR_TAIL`;
    writeExecutable(
      stand.candidate,
      `#!/bin/sh\nprintf '%s\\n' '${largeStderr}' >&2\nexit 7\n`,
    );

    for (const run of [
      () => probeArtifactVersion(stand.candidate),
      () => version(stand.candidate),
    ]) {
      const error = await captureRejection(run);
      expect(error.message).toContain('stitchwire-candidate');
      expect(error.message).toContain('exited 7');
      expect(error.message).toContain('_STDERR_TAIL');
      expect(error.message).not.toContain('STDERR_HEAD_');
      expect(error.message.length).toBeLessThanOrEqual(DIAGNOSTIC_EXCERPT_CHARS + 128);
    }

    // When stderr is empty, non-zero exit falls back to bounded stdout detail.
    writeValidRuntime(stand.candidate, '0.60.1');
    writeExecutable(
      stand.baseline,
      '#!/bin/sh\nprintf "stdout-failure-detail\\n"\nexit 9\n',
    );

    for (const run of [
      () => probeArtifactVersion(stand.baseline),
      () => version(stand.baseline),
    ]) {
      const error = await captureRejection(run);
      expect(error.message).toContain('stitchwire-baseline');
      expect(error.message).toContain('exited 9');
      expect(error.message).toContain('stdout-failure-detail');
    }

    // Non-zero exit with neither stderr nor stdout reports status cleanly without a dangling colon.
    writeExecutable(stand.baseline, '#!/bin/sh\nexit 12\n');
    const silentError = await captureRejection(() =>
      probeArtifactVersion(stand.baseline),
    );
    expect(silentError.message).toBe(
      'version probe for stitchwire-baseline failed (exited 12)',
    );
  } finally {
    stand.cleanup();
  }
});

test('unavailable or non-executable binary fails with COMMAND_UNAVAILABLE and preserves cause', async () => {
  const stand = createStand();
  try {
    const missing = join(stand.inputs, 'stitchwire-missing');
    for (const run of [() => probeArtifactVersion(missing), () => version(missing)]) {
      const error = await captureRejection(run);
      expect(error.message).toContain('stitchwire-missing');
      expect(error.message).toContain('COMMAND_UNAVAILABLE');
      expect(error.cause).toBeInstanceOf(NativeCommandError);
      expect(instanceOf(NativeCommandError, error.cause).code).toBe(
        'COMMAND_UNAVAILABLE',
      );
    }

    // Non-executable file fails cleanly in the probe.
    chmodSync(stand.candidate, 0o644);
    const error = await captureRejection(() => probeArtifactVersion(stand.candidate));
    expect(error.message).toContain('stitchwire-candidate');
    expect(error.message).toContain('COMMAND_UNAVAILABLE');
    expect(error.cause).toBeInstanceOf(NativeCommandError);
    expect(instanceOf(NativeCommandError, error.cause).code).toBe('COMMAND_UNAVAILABLE');
  } finally {
    stand.cleanup();
  }
});

test('output-budget overflow terminates the child process and fails with output-budget across both entry points', async () => {
  const stand = createStand();
  const pidFiles: string[] = [];
  try {
    const runCases: Array<{
      name: string;
      pidFile: string;
      invoke: () => Promise<unknown>;
      expectedLimit: number;
    }> = [
      {
        name: 'probeArtifactVersion',
        pidFile: join(stand.work, 'overflow-direct.pid'),
        invoke: () => probeArtifactVersion(stand.candidate, { maxOutputBytes: 1_024 }),
        expectedLimit: 1_024,
      },
      {
        name: 'harness.version',
        pidFile: join(stand.work, 'overflow-harness.pid'),
        invoke: () => version(stand.candidate, { maxOutputBytes: 1_024 }),
        expectedLimit: 1_024,
      },
    ];

    for (const entry of runCases) {
      pidFiles.push(entry.pidFile);
      writeExecutable(stand.candidate, overflowingScript(entry.pidFile));
      const error = await captureRejection(entry.invoke);
      expect(error.message).toContain('stitchwire-candidate');
      expect(error.message).toContain('output-budget');
      expect(error.message).toContain(`${entry.expectedLimit}-byte`);
      expect(error.cause).toBeInstanceOf(NativeCommandError);
      const cause = instanceOf(NativeCommandError, error.cause);
      expect(cause.code).toBe('COMMAND_LIMIT');
      expect(cause.reason).toBe('output-budget');

      const pid = readRecordedPid(entry.pidFile);
      expect(await untilGone(pid)).toBe(true);
    }
  } finally {
    for (const pidFile of pidFiles) killIfAlive(pidFile);
    stand.cleanup();
  }
});

test('hanging binary trapping SIGTERM hits deadline and its child PID terminates across both entry points', async () => {
  const stand = createStand();
  const pidFiles: string[] = [];
  try {
    // A deadline that passes before the shell has recorded its PID proves nothing about a trapping
    // binary, so such a try is repeated with twice the time, up to a ceiling.
    const MAX_DEADLINE_MS = 8_000;
    const runCases: Array<{
      pidFile: string;
      invoke: (timeoutMs: number) => Promise<unknown>;
    }> = [
      {
        pidFile: join(stand.work, 'hang-direct.pid'),
        invoke: (timeoutMs) => probeArtifactVersion(stand.candidate, { timeoutMs }),
      },
      {
        pidFile: join(stand.work, 'hang-harness.pid'),
        invoke: (timeoutMs) => version(stand.candidate, { timeoutMs }),
      },
    ];

    for (const entry of runCases) {
      pidFiles.push(entry.pidFile);
      writeExecutable(stand.candidate, hangingScript(entry.pidFile));
      for (let timeoutMs = 1_000; timeoutMs <= MAX_DEADLINE_MS; timeoutMs *= 2) {
        const error = await captureRejection(() => entry.invoke(timeoutMs));
        expect(error.message).toContain('stitchwire-candidate');
        expect(error.message).toContain('deadline');
        expect(error.message).toContain('timed out');
        expect(error.cause).toBeInstanceOf(NativeCommandError);
        const cause = instanceOf(NativeCommandError, error.cause);
        expect(cause.code).toBe('COMMAND_LIMIT');
        expect(cause.reason).toBe('deadline');
        if (existsSync(entry.pidFile)) break;
      }

      const pid = readRecordedPid(entry.pidFile);
      expect(await untilGone(pid)).toBe(true);
    }
  } finally {
    for (const pidFile of pidFiles) killIfAlive(pidFile);
    stand.cleanup();
  }
});
