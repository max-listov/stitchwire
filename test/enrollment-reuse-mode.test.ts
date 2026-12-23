import { afterAll, describe, expect, test } from 'bun:test';
import {
  chmodSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  type Stats,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { RegularFileError, type RegularFileRefusal } from 'stitchkit/files';
import { z } from 'zod';
import type { EnrollmentArtifact } from '../packages/contracts/src/enrollment/request.ts';
import { errnoOf } from '../packages/local-client/src/errno.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import {
  fileDigest,
  installArtifact,
  verifyArtifactPath,
} from '../packages/runtime/src/enrollment/artifact.ts';
import {
  EnrollmentError,
  failureOf,
} from '../packages/runtime/src/enrollment/failure.ts';
import { writeOnce } from '../packages/runtime/src/enrollment/files.ts';
import type {
  Installation,
  Supervision,
} from '../packages/runtime/src/enrollment/installation.ts';
import { checkUnitFile } from '../packages/runtime/src/enrollment/systemd.ts';
import { instanceOf } from './narrow.ts';

const REPO_ROOT = resolve(import.meta.dir, '..');
const SYSTEMD_MODULE = resolve(REPO_ROOT, 'packages/runtime/src/enrollment/systemd.ts');
const FAILURE_MODULE = resolve(REPO_ROOT, 'packages/runtime/src/enrollment/failure.ts');

const root = realpathSync(mkdtempSync('/tmp/wire-reuse-mode-'));
afterAll(() => rmSync(root, { recursive: true, force: true }));

function caseDir(name: string): string {
  const dir = join(root, `${name}-${crypto.randomUUID().slice(0, 8)}`);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  return dir;
}

function writeWithMode(path: string, content: Uint8Array | string, mode: number): Stats {
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  writeFileSync(path, content);
  chmodSync(path, mode);
  return lstatSync(path);
}

function expectFileUnchanged(
  path: string,
  before: Stats,
  mode: number,
  expected: Uint8Array | string,
): void {
  const after = lstatSync(path);
  expect(after.isFile()).toBe(true);
  expect(after.ino).toBe(before.ino);
  expect(after.mode & 0o7777).toBe(mode);
  if (typeof expected === 'string') expect(readFileSync(path, 'utf8')).toBe(expected);
  else expect(readFileSync(path).equals(expected)).toBe(true);
}

function captureError(run: () => void): unknown {
  try {
    run();
    return null;
  } catch (error) {
    return error;
  }
}

function expectArtifactMismatch(
  run: () => void,
  regularReason?: RegularFileRefusal,
): void {
  const error = captureError(run);
  expect(error).toBeInstanceOf(EnrollmentError);
  expect(instanceOf(EnrollmentError, error).code).toBe('artifact-mismatch');
  if (regularReason !== undefined) {
    expect(instanceOf(EnrollmentError, error).cause).toBeInstanceOf(RegularFileError);
    expect(
      instanceOf(RegularFileError, instanceOf(EnrollmentError, error).cause).reason,
    ).toBe(regularReason);
  }
}

const UnitProbeResultSchema = z.strictObject({
  ok: z.boolean(),
  unitPath: z.string(),
  enrollmentCode: z.string().nullable(),
  causeName: z.string().nullable(),
  causeReason: z.string().nullable(),
  failureCode: z.string().nullable(),
  systemCode: z.string().nullable(),
});
type UnitProbeResult = z.infer<typeof UnitProbeResultSchema>;

/**
 * Run `publishUnit` or `checkUnit` in a child process whose `HOME` is `homeDir` so `node:os`
 * `homedir()` resolves `~/.config/systemd/user` strictly inside the fixture without touching the
 * host user's systemd directory or mutating the test runner's environment.
 */
function runUnitProbe(
  homeDir: string,
  action: 'publish' | 'check',
  payload: Installation | Supervision,
): UnitProbeResult {
  const script = `
    import { RegularFileError } from 'stitchkit/files';
    import { EnrollmentError, failureOf } from ${JSON.stringify(FAILURE_MODULE)};
    import { checkUnit, publishUnit, unitFile } from ${JSON.stringify(SYSTEMD_MODULE)};
    const [action, raw] = Bun.argv.slice(1);
    const data = JSON.parse(raw);
    const supervision = action === 'publish' ? data.supervision : data;
    const unitPath = unitFile(supervision);
    try {
      if (action === 'publish') publishUnit(data);
      else await checkUnit(data);
      console.log(JSON.stringify({
        ok: true, unitPath, enrollmentCode: null, causeName: null, causeReason: null, failureCode: null, systemCode: null,
      }));
    } catch (error) {
      const failure = failureOf(error, action === 'publish' ? 'supervisor-unit' : 'preflight');
      const cause = error instanceof Error ? error.cause : undefined;
      console.log(JSON.stringify({
        ok: false,
        unitPath,
        enrollmentCode: error instanceof EnrollmentError ? error.code : null,
        causeName: cause instanceof Error ? cause.name : null,
        causeReason: cause instanceof RegularFileError ? cause.reason : null,
        failureCode: failure.code,
        systemCode: failure.systemCode,
      }));
    }
  `;
  const result = Bun.spawnSync(
    [process.execPath, '-e', script, action, JSON.stringify(payload)],
    {
      cwd: REPO_ROOT,
      env: { HOME: homeDir, PATH: process.env.PATH ?? '/usr/bin:/bin' },
      stdout: 'pipe',
      stderr: 'pipe',
    },
  );
  if (result.exitCode !== 0) {
    throw new Error(
      `unit probe failed (${result.exitCode}): ${result.stderr.toString()}`,
    );
  }
  return UnitProbeResultSchema.parse(JSON.parse(result.stdout.toString().trim()));
}

function makeUnitCase(label: string, unitText: string) {
  const homeDir = caseDir(label);
  const unitName = `stitchwire-${label}-${crypto.randomUUID().slice(0, 8)}.service`;
  const unitDir = join(homeDir, '.config/systemd/user');
  const unitPath = join(unitDir, unitName);
  const destination = join(homeDir, 'bin/stitchwire');
  const installation: Installation = {
    supervision: {
      bun: process.execPath,
      scope: 'user',
      unit: unitName,
      unitSha256: sha256(unitText),
      destination,
    },
    artifact: {
      source: join(homeDir, 'source/stitchwire'),
      destination,
      sha256: sha256('artifact-bytes'),
    },
    unitText,
  };
  return { homeDir, unitDir, unitPath, installation };
}

describe('writeOnce mode, type and byte verification on reuse', () => {
  for (const mode of [0o700, 0o600] as const) {
    const label = mode.toString(8).padStart(4, '0');
    const wrongModes = mode === 0o700 ? [0o644, 0o755, 0o1700] : [0o644, 0o660, 0o1600];

    test(`mode ${label}: creates exact mode and reuses matching regular file preserving inode`, () => {
      const target = join(caseDir(`write-once-ok-${label}`), 'file');
      const bytes = Buffer.from(`payload-for-${label}\n`);

      writeOnce(target, bytes, mode);
      const first = lstatSync(target);
      expectFileUnchanged(target, first, mode, bytes);

      writeOnce(target, bytes, mode);
      expectFileUnchanged(target, first, mode, bytes);
    });

    test(`mode ${label}: refuses wrong modes (${wrongModes.map((m) => m.toString(8)).join(', ')}) leaving file untouched`, () => {
      const bytes = Buffer.from(`payload-wrong-mode-${label}\n`);
      for (const badMode of wrongModes) {
        const target = join(
          caseDir(`write-once-bad-${label}-${badMode.toString(8)}`),
          'file',
        );
        const before = writeWithMode(target, bytes, badMode);

        expect(errnoOf(captureError(() => writeOnce(target, bytes, mode)))).toBe(
          'EEXIST',
        );
        expectFileUnchanged(target, before, badMode, bytes);
      }
    });

    test(`mode ${label}: refuses live symlink, dangling symlink, directory and corrupted bytes`, () => {
      const bytes = Buffer.from(`payload-types-${label}\n`);

      // Live symlink to matching file with expected mode.
      const symDir = caseDir(`write-once-symlink-${label}`);
      const backing = join(symDir, 'backing');
      const link = join(symDir, 'link');
      const backingBefore = writeWithMode(backing, bytes, mode);
      symlinkSync(backing, link);
      expect(errnoOf(captureError(() => writeOnce(link, bytes, mode)))).toBe('EEXIST');
      expect(lstatSync(link).isSymbolicLink()).toBe(true);
      expectFileUnchanged(backing, backingBefore, mode, bytes);

      // Dangling symlink.
      const dangDir = caseDir(`write-once-dangling-${label}`);
      const dangling = join(dangDir, 'dangling');
      symlinkSync(join(dangDir, 'missing'), dangling);
      expect(errnoOf(captureError(() => writeOnce(dangling, bytes, mode)))).toBe(
        'EEXIST',
      );
      expect(lstatSync(dangling).isSymbolicLink()).toBe(true);

      // Directory at target.
      const dirTarget = join(caseDir(`write-once-dir-${label}`), 'subdir');
      mkdirSync(dirTarget, { mode: 0o700 });
      expect(errnoOf(captureError(() => writeOnce(dirTarget, bytes, mode)))).toBe(
        'EEXIST',
      );
      expect(lstatSync(dirTarget).isDirectory()).toBe(true);

      // Corrupted bytes with valid mode.
      const corrupted = Buffer.from(`corrupted-for-${label}\n`);
      const corruptPath = join(caseDir(`write-once-corrupt-${label}`), 'file');
      const before = writeWithMode(corruptPath, corrupted, mode);
      expect(errnoOf(captureError(() => writeOnce(corruptPath, bytes, mode)))).toBe(
        'EEXIST',
      );
      expectFileUnchanged(corruptPath, before, mode, corrupted);
    });
  }
});

describe('runtime artifact reuse mode and type verification (0700)', () => {
  const runtimeBytes = Buffer.from('#!/usr/bin/env bun\nconsole.log("0.0.0-test");\n');
  const runtimeSha = sha256(runtimeBytes);

  function makeArtifact(dir: string): EnrollmentArtifact {
    const source = join(dir, 'source/stitchwire');
    writeWithMode(source, runtimeBytes, 0o755);
    return {
      source,
      destination: join(dir, 'installed/bin/stitchwire'),
      sha256: runtimeSha,
    };
  }

  test('fresh install accepts 0755 source, writes 0700 destination, and reuses destination after source removal', () => {
    const artifact = makeArtifact(caseDir('artifact-fresh-and-reuse'));
    expect(lstatSync(artifact.source).mode & 0o7777).toBe(0o755);
    expect(fileDigest(artifact.source)).toBe(runtimeSha);
    expect(verifyArtifactPath(artifact)).toBe(artifact.source);

    installArtifact(artifact);
    const first = lstatSync(artifact.destination);
    expectFileUnchanged(artifact.destination, first, 0o700, runtimeBytes);

    // Resume / second-owner contract: once installed, source no longer needs to exist.
    rmSync(artifact.source);
    expect(verifyArtifactPath(artifact)).toBe(artifact.destination);
    installArtifact(artifact);
    expectFileUnchanged(artifact.destination, first, 0o700, runtimeBytes);
  });

  test('preflight and installArtifact refuse reused runtime with wrong modes (0644, 0755, 01700)', () => {
    for (const badMode of [0o644, 0o755, 0o1700]) {
      const artifact = makeArtifact(caseDir(`artifact-badmode-${badMode.toString(8)}`));
      const before = writeWithMode(artifact.destination, runtimeBytes, badMode);

      expectArtifactMismatch(() => verifyArtifactPath(artifact), 'rejected');
      expectArtifactMismatch(() => installArtifact(artifact), 'rejected');
      expectFileUnchanged(artifact.destination, before, badMode, runtimeBytes);
    }
  });

  test('preflight and installArtifact refuse live symlink, dangling symlink, directory and corrupted 0700 runtime', () => {
    // Live symlink pointing to matching 0700 file.
    const symDir = caseDir('artifact-symlink');
    const symArtifact = makeArtifact(symDir);
    mkdirSync(dirname(symArtifact.destination), { recursive: true, mode: 0o700 });
    const backing = join(symDir, 'backing-runtime');
    const backingBefore = writeWithMode(backing, runtimeBytes, 0o700);
    symlinkSync(backing, symArtifact.destination);
    expectArtifactMismatch(() => verifyArtifactPath(symArtifact), 'symbolic-link');
    expectArtifactMismatch(() => installArtifact(symArtifact), 'symbolic-link');
    expect(lstatSync(symArtifact.destination).isSymbolicLink()).toBe(true);
    expectFileUnchanged(backing, backingBefore, 0o700, runtimeBytes);

    // Dangling symlink at destination (even when 0755 source exists).
    const dangDir = caseDir('artifact-dangling');
    const dangArtifact = makeArtifact(dangDir);
    mkdirSync(dirname(dangArtifact.destination), { recursive: true, mode: 0o700 });
    symlinkSync(join(dangDir, 'missing-target'), dangArtifact.destination);
    expectArtifactMismatch(() => verifyArtifactPath(dangArtifact), 'symbolic-link');
    expectArtifactMismatch(() => installArtifact(dangArtifact), 'symbolic-link');
    expect(lstatSync(dangArtifact.destination).isSymbolicLink()).toBe(true);

    // Directory at destination.
    const dirArtifact = makeArtifact(caseDir('artifact-directory'));
    mkdirSync(dirArtifact.destination, { recursive: true, mode: 0o700 });
    expectArtifactMismatch(() => verifyArtifactPath(dirArtifact), 'not-regular');
    expectArtifactMismatch(() => installArtifact(dirArtifact), 'not-regular');
    expect(lstatSync(dirArtifact.destination).isDirectory()).toBe(true);

    // Corrupted bytes with valid mode 0700.
    const corruptArtifact = makeArtifact(caseDir('artifact-corrupt'));
    const corrupted = Buffer.from('#!/usr/bin/env bun\nconsole.log("corrupted");\n');
    const before = writeWithMode(corruptArtifact.destination, corrupted, 0o700);
    expectArtifactMismatch(() => verifyArtifactPath(corruptArtifact));
    expectArtifactMismatch(() => installArtifact(corruptArtifact));
    expectFileUnchanged(corruptArtifact.destination, before, 0o700, corrupted);
  });
});

describe('systemd unit reuse mode and type verification (0600)', () => {
  const unitText =
    '[Unit]\nDescription=StitchWire test agent\n\n[Service]\nExecStart=/bin/true\n';

  test('publishUnit creates 0600 unit, reuses exact 0600 unit preserving inode, and checkUnit passes file check', () => {
    const { homeDir, installation } = makeUnitCase('unit-ok', unitText);

    const published = runUnitProbe(homeDir, 'publish', installation);
    expect(published.ok).toBe(true);
    const first = lstatSync(published.unitPath);
    expectFileUnchanged(published.unitPath, first, 0o600, unitText);

    const republished = runUnitProbe(homeDir, 'publish', installation);
    expect(republished.ok).toBe(true);
    expectFileUnchanged(published.unitPath, first, 0o600, unitText);

    const checked = runUnitProbe(homeDir, 'check', installation.supervision);
    // File check passed: on Linux with systemd `checked.ok` is true; on macOS or headless hosts
    // without user systemd, only `systemctl` fails (`supervisor-failed` / `COMMAND_UNAVAILABLE`).
    expect(checked.failureCode).not.toBe('runtime-conflict');
    expect(checked.failureCode).not.toBe('permission-denied');
    expect(
      checked.ok ||
        checked.failureCode === 'supervisor-failed' ||
        checked.systemCode === 'COMMAND_UNAVAILABLE',
    ).toBe(true);
  });

  test('checkUnit and publishUnit refuse wrong modes (0644, 0660, 01600) leaving file untouched', () => {
    for (const badMode of [0o644, 0o660, 0o1600]) {
      const { homeDir, unitPath, installation } = makeUnitCase(
        `unit-bad-${badMode.toString(8)}`,
        unitText,
      );
      const before = writeWithMode(unitPath, unitText, badMode);

      expect(runUnitProbe(homeDir, 'check', installation.supervision)).toMatchObject({
        ok: false,
        enrollmentCode: 'runtime-conflict',
        causeName: 'RegularFileError',
        causeReason: 'rejected',
      });
      expect(runUnitProbe(homeDir, 'publish', installation)).toMatchObject({
        ok: false,
        enrollmentCode: 'runtime-conflict',
      });
      expectFileUnchanged(unitPath, before, badMode, unitText);
    }
  });

  test('checkUnit and publishUnit refuse live symlink, dangling symlink, directory and corrupted 0600 unit', () => {
    // Live symlink pointing to matching 0600 unit file.
    {
      const { homeDir, unitDir, unitPath, installation } = makeUnitCase(
        'unit-symlink',
        unitText,
      );
      mkdirSync(unitDir, { recursive: true, mode: 0o700 });
      const backing = join(homeDir, 'backing.service');
      const backingBefore = writeWithMode(backing, unitText, 0o600);
      symlinkSync(backing, unitPath);

      expect(runUnitProbe(homeDir, 'check', installation.supervision)).toMatchObject({
        ok: false,
        enrollmentCode: 'runtime-conflict',
        causeName: 'RegularFileError',
        causeReason: 'symbolic-link',
      });
      expect(runUnitProbe(homeDir, 'publish', installation)).toMatchObject({
        ok: false,
        enrollmentCode: 'runtime-conflict',
      });
      expect(lstatSync(unitPath).isSymbolicLink()).toBe(true);
      expectFileUnchanged(backing, backingBefore, 0o600, unitText);
    }

    // Dangling symlink at unit path.
    {
      const { homeDir, unitDir, unitPath, installation } = makeUnitCase(
        'unit-dangling',
        unitText,
      );
      mkdirSync(unitDir, { recursive: true, mode: 0o700 });
      symlinkSync(join(homeDir, 'missing.service'), unitPath);

      expect(runUnitProbe(homeDir, 'check', installation.supervision)).toMatchObject({
        ok: false,
        enrollmentCode: 'runtime-conflict',
        causeName: 'RegularFileError',
        causeReason: 'symbolic-link',
      });
      expect(runUnitProbe(homeDir, 'publish', installation)).toMatchObject({
        ok: false,
        enrollmentCode: 'runtime-conflict',
      });
      expect(lstatSync(unitPath).isSymbolicLink()).toBe(true);
    }

    // Directory at unit path.
    {
      const { homeDir, unitPath, installation } = makeUnitCase('unit-dir', unitText);
      mkdirSync(unitPath, { recursive: true, mode: 0o700 });

      expect(runUnitProbe(homeDir, 'check', installation.supervision)).toMatchObject({
        ok: false,
        enrollmentCode: 'runtime-conflict',
        causeName: 'RegularFileError',
        causeReason: 'not-regular',
      });
      expect(runUnitProbe(homeDir, 'publish', installation)).toMatchObject({
        ok: false,
        enrollmentCode: 'runtime-conflict',
      });
      expect(lstatSync(unitPath).isDirectory()).toBe(true);
    }

    // Corrupted bytes with valid mode 0600.
    {
      const { homeDir, unitPath, installation } = makeUnitCase('unit-corrupt', unitText);
      const corrupted = '[Service]\nExecStart=/bin/false\n';
      const before = writeWithMode(unitPath, corrupted, 0o600);

      expect(runUnitProbe(homeDir, 'check', installation.supervision)).toMatchObject({
        ok: false,
        enrollmentCode: 'runtime-conflict',
      });
      expect(runUnitProbe(homeDir, 'publish', installation)).toMatchObject({
        ok: false,
        enrollmentCode: 'runtime-conflict',
      });
      expectFileUnchanged(unitPath, before, 0o600, corrupted);
    }
  });

  test('checkUnitFile accepts absent and exact 0600 unit', () => {
    const dir = caseDir('unit-direct-file');
    const unitSha = sha256(unitText);
    expect(() => checkUnitFile(join(dir, 'absent.service'), unitSha)).not.toThrow();

    const valid = join(dir, 'valid.service');
    writeWithMode(valid, unitText, 0o600);
    expect(() => checkUnitFile(valid, unitSha)).not.toThrow();
  });

  test.skipIf(process.getuid?.() === 0)(
    'checkUnitFile, checkUnit, publishUnit and reused artifact verification preserve OS EACCES',
    () => {
      const unitSha = sha256(unitText);
      const { homeDir, unitPath, installation } = makeUnitCase('unit-eacces', unitText);
      writeWithMode(unitPath, unitText, 0o000);
      try {
        const directError = captureError(() => checkUnitFile(unitPath, unitSha));
        expect(failureOf(directError, 'preflight')).toMatchObject({
          code: 'permission-denied',
          systemCode: 'EACCES',
        });
        expect(runUnitProbe(homeDir, 'check', installation.supervision)).toMatchObject({
          ok: false,
          enrollmentCode: null,
          failureCode: 'permission-denied',
          systemCode: 'EACCES',
        });
      } finally {
        chmodSync(unitPath, 0o600);
      }

      const roCase = makeUnitCase('unit-publish-eacces', unitText);
      mkdirSync(roCase.unitDir, { recursive: true, mode: 0o700 });
      chmodSync(roCase.unitDir, 0o500);
      try {
        expect(
          runUnitProbe(roCase.homeDir, 'publish', roCase.installation),
        ).toMatchObject({
          ok: false,
          enrollmentCode: null,
          failureCode: 'permission-denied',
          systemCode: 'EACCES',
        });
      } finally {
        chmodSync(roCase.unitDir, 0o700);
      }

      // Unreadable reused artifact destination preserves EACCES as systemCode under artifact-mismatch.
      const artDir = caseDir('artifact-eacces');
      const artDst = join(artDir, 'stitchwire');
      const artBytes = '#!/bin/sh\necho 0.60.1\n';
      writeWithMode(artDst, artBytes, 0o000);
      try {
        const error = captureError(() =>
          verifyArtifactPath({
            source: join(artDir, 'missing-source'),
            destination: artDst,
            sha256: sha256(artBytes),
          }),
        );
        expect(failureOf(error, 'artifact')).toMatchObject({
          code: 'artifact-mismatch',
          systemCode: 'EACCES',
        });
      } finally {
        chmodSync(artDst, 0o700);
      }
    },
  );
});
