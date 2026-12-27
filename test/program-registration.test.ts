import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ProductBriefStatusSchema, ProgramRegistrationSchema } from 'stitchkit/products';
import {
  defaultRegistrationTarget,
  isRunningInstalledCommand,
  PROGRAM_ID,
  PROGRAM_NAME,
  registerInstalledProgram,
  reportRegistrationFailure,
  unregisterInstalledProgram,
} from '../packages/runtime/src/service/program-registration.ts';

/**
 * Program registration for StitchMux (`~/.config/stitchmux/programs/stitchwire.json`):
 * - creates the folder and file even when StitchMux is not installed yet; repeat is `unchanged`
 * - single file with executable command path on install, unchanged on repeat
 * - `unregisterProgram` removes only its own entry and leaves foreign entries intact (`of-another`)
 * - non-directory / unreadable `programs` returns `{ status: 'failed', reason }` without throwing
 * - source checkouts and tests never touch the real `~/.config/stitchmux/programs`.
 */

const CLI = join(import.meta.dir, '..', 'packages', 'runtime', 'src', 'cli', 'main.ts');
let workDir = '';

beforeAll(() => {
  workDir = mkdtempSync(join(tmpdir(), 'wire-program-reg-'));
});

afterAll(() => {
  if (workDir !== '') rmSync(workDir, { recursive: true, force: true });
});

async function runBrief(command: readonly string[], home: string) {
  const child = Bun.spawn([...command, 'status', '--brief', '--json'], {
    stdout: 'pipe',
    stderr: 'pipe',
    env: { PATH: process.env.PATH, HOME: home },
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  expect({ code, stderr }).toEqual({ code: 0, stderr: '' });
  return ProductBriefStatusSchema.parse(JSON.parse(stdout));
}

describe('program registration', () => {
  test('creates the programs folder and file even when StitchMux is not installed yet, and returns unchanged on repeat', () => {
    const fakeHome = join(workDir, 'fresh-home');
    mkdirSync(fakeHome, { recursive: true });
    const target = defaultRegistrationTarget(fakeHome);

    expect(existsSync(join(fakeHome, '.config', 'stitchmux'))).toBe(false);
    expect(registerInstalledProgram(target)).toEqual({ status: 'registered' });
    expect(readdirSync(target.directory)).toEqual([`${PROGRAM_ID}.json`]);
    expect(
      ProgramRegistrationSchema.parse(
        JSON.parse(readFileSync(join(target.directory, `${PROGRAM_ID}.json`), 'utf8')),
      ),
    ).toEqual({
      name: PROGRAM_NAME,
      command: [target.command],
    });
    expect(registerInstalledProgram(target)).toEqual({ status: 'unchanged' });
    expect(readdirSync(target.directory)).toEqual([`${PROGRAM_ID}.json`]);
  });

  test('registers one file whose command executes, stays unchanged on repeat, and unregisters only its own', async () => {
    const fakeHome = join(workDir, 'reader-home');
    const readerParent = join(fakeHome, '.config', 'stitchmux');
    const binDir = join(fakeHome, '.local', 'bin');
    mkdirSync(readerParent, { recursive: true });
    mkdirSync(binDir, { recursive: true });

    const target = defaultRegistrationTarget(fakeHome);
    writeFileSync(target.command, `#!/bin/sh\nexec bun ${JSON.stringify(CLI)} "$@"\n`);
    chmodSync(target.command, 0o755);

    expect(registerInstalledProgram(target)).toEqual({ status: 'registered' });
    expect(readdirSync(target.directory)).toEqual([`${PROGRAM_ID}.json`]);

    const filePath = join(target.directory, `${PROGRAM_ID}.json`);
    const registered = ProgramRegistrationSchema.parse(
      JSON.parse(readFileSync(filePath, 'utf8')),
    );
    expect(registered).toEqual({
      name: PROGRAM_NAME,
      command: [target.command],
    });

    const brief = await runBrief(registered.command, fakeHome);
    expect(brief.tool).toBe(PROGRAM_ID);

    // Repeating registration renews nothing and never creates a second file.
    expect(registerInstalledProgram(target)).toEqual({ status: 'unchanged' });
    expect(readdirSync(target.directory)).toEqual([`${PROGRAM_ID}.json`]);

    // Unregistering with a different path leaves this registration untouched.
    expect(
      unregisterInstalledProgram({
        directory: target.directory,
        command: join(fakeHome, '.local', 'bin', 'other-program'),
      }),
    ).toEqual({ status: 'of-another' });
    expect(existsSync(filePath)).toBe(true);

    // Unregistering with the same path removes only its own file.
    expect(unregisterInstalledProgram(target)).toEqual({ status: 'removed' });
    expect(existsSync(filePath)).toBe(false);
    expect(unregisterInstalledProgram(target)).toEqual({ status: 'absent' });
  });

  test('a regular file in place of programs returns failed with reason, prints it, and lets install/uninstall finish', async () => {
    const home = join(workDir, 'file-at-programs-home');
    mkdirSync(join(home, '.config', 'stitchmux'), { recursive: true });
    mkdirSync(join(home, '.local', 'bin'), { recursive: true });

    const target = defaultRegistrationTarget(home);
    writeFileSync(target.command, `#!/bin/sh\nexec bun ${JSON.stringify(CLI)} "$@"\n`);
    chmodSync(target.command, 0o755);
    // Regular file standing where the `programs` directory belongs.
    writeFileSync(target.directory, 'not a directory');

    const regOutcome = registerInstalledProgram(target);
    expect(regOutcome.status).toBe('failed');
    if (regOutcome.status === 'failed')
      expect(regOutcome.reason.length).toBeGreaterThan(0);

    const unregOutcome = unregisterInstalledProgram(target);
    expect(unregOutcome.status).toBe('failed');
    if (unregOutcome.status === 'failed')
      expect(unregOutcome.reason.length).toBeGreaterThan(0);

    const said: string[] = [];
    reportRegistrationFailure(regOutcome, (line) => said.push(line));
    reportRegistrationFailure(unregOutcome, (line) => said.push(line));
    expect(said).toHaveLength(2);
    for (const line of said) expect(line).toStartWith('StitchMux keeps its list');

    // The installed program itself still works cleanly.
    expect((await runBrief([target.command], home)).tool).toBe(PROGRAM_ID);

    // Removing the blocking file restores the normal single-entry registration path.
    rmSync(target.directory);
    expect(registerInstalledProgram(target)).toEqual({ status: 'registered' });
    expect(readdirSync(target.directory)).toEqual([`${PROGRAM_ID}.json`]);
    expect(
      ProgramRegistrationSchema.parse(
        JSON.parse(readFileSync(join(target.directory, `${PROGRAM_ID}.json`), 'utf8')),
      ),
    ).toEqual({
      name: PROGRAM_NAME,
      command: [target.command],
    });
  });

  test('guards against writing when running from source or from another executable path', async () => {
    const fakeHome = join(workDir, 'source-guard-home');
    const readerParent = join(fakeHome, '.config', 'stitchmux');
    const binDir = join(fakeHome, '.local', 'bin');
    mkdirSync(readerParent, { recursive: true });
    mkdirSync(binDir, { recursive: true });

    const target = defaultRegistrationTarget(fakeHome);
    writeFileSync(target.command, '#!/bin/sh\nexit 0\n');
    chmodSync(target.command, 0o755);

    expect(
      isRunningInstalledCommand(target.command, {
        standalone: false,
        execPath: target.command,
      }),
    ).toBe(false);
    expect(
      isRunningInstalledCommand(target.command, {
        standalone: true,
        execPath: join(fakeHome, 'other'),
      }),
    ).toBe(false);
    expect(
      isRunningInstalledCommand(target.command, {
        standalone: true,
        execPath: target.command,
      }),
    ).toBe(true);

    // Real subprocess `service settle` from source must NOT write into `$HOME/.config/stitchmux/programs`.
    const child = Bun.spawn(['bun', CLI, 'service', 'settle'], {
      stdout: 'pipe',
      stderr: 'pipe',
      env: { PATH: process.env.PATH, HOME: fakeHome },
    });
    const code = await child.exited;
    expect(code).toBe(0);
    expect(existsSync(target.directory)).toBe(false);
  });
});
