import { afterAll, describe, expect, test } from 'bun:test';
import {
  chmodSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import {
  BUN_NOT_FOUND,
  BUN_PLACES,
  runtimeHeader,
  withRuntimeHeader,
} from '../scripts/runtime-header.ts';

const work = mkdtempSync(join(tmpdir(), 'stitchwire-header-'));
afterAll(() => rmSync(work, { recursive: true, force: true }));

/** The shells that stand behind `/bin/sh` on the supported machines, as far as this one has them. */
const SHELLS = ['/bin/sh', '/bin/dash', '/bin/bash'].filter((shell) => Bun.which(shell));
const PRINT_ARGS = 'console.log(JSON.stringify(process.argv.slice(2)));\n';

/** A Bun at `path` that says which one it is before it runs the file. */
function placeBun(path: string, name: string): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, `#!/bin/sh\necho ${name}\nexec "${process.execPath}" "$@"\n`);
  chmodSync(path, 0o755);
}

/** The system places are moved into the scratch: a Bun of this machine must not answer for them. */
const system = join(work, 'system/bun');
const places = BUN_PLACES.map((place) => (place.startsWith('/') ? system : place));

function command(folder: string, body = PRINT_ARGS): string {
  const path = join(work, folder, 'stitchwire');
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, runtimeHeader(places) + body);
  chmodSync(path, 0o755);
  return path;
}

function run(argv: string[], env: Record<string, string>) {
  const ran = Bun.spawnSync(argv, { env, stdout: 'pipe', stderr: 'pipe' });
  return {
    exitCode: ran.exitCode,
    stdout: ran.stdout.toString(),
    stderr: ran.stderr.toString(),
  };
}

const CLEAN_PATH = '/usr/bin:/bin';

describe('the head of the standalone runtime', () => {
  test('finds Bun on PATH, then in the home folder, then in a system place', () => {
    const file = command('order');
    const home = join(work, 'order-home');
    const onPath = join(work, 'order-path');
    const env = { HOME: home, PATH: `${onPath}:${CLEAN_PATH}` };
    const bare = { HOME: home, PATH: CLEAN_PATH };

    placeBun(system, 'system');
    expect(run([file], bare)).toEqual({
      exitCode: 0,
      stdout: 'system\n[]\n',
      stderr: '',
    });
    placeBun(join(home, '.bun/bin/bun'), 'home');
    expect(run([file], bare)).toEqual({ exitCode: 0, stdout: 'home\n[]\n', stderr: '' });
    placeBun(join(onPath, 'bun'), 'path');
    expect(run([file], env)).toEqual({ exitCode: 0, stdout: 'path\n[]\n', stderr: '' });
    rmSync(dirname(system), { recursive: true });
  });

  test.each(SHELLS)(
    '%s hands over arguments and the exit code, and adds nothing of its own',
    (shell) => {
      const home = join(work, 'arguments-home');
      mkdirSync(join(home, '.bun/bin'), { recursive: true });
      rmSync(join(home, '.bun/bin/bun'), { force: true });
      symlinkSync(process.execPath, join(home, '.bun/bin/bun'));
      const file = command('with a space', `${PRINT_ARGS}process.exit(7);\n`);
      const args = ['call', 'a b', '', '$HOME', '*', '"quoted"', '--', '-e'];
      expect(run([shell, file, ...args], { HOME: home, PATH: CLEAN_PATH })).toEqual({
        exitCode: 7,
        stdout: `${JSON.stringify(args)}\n`,
        stderr: '',
      });
    },
  );

  test('without Bun the only line on stderr is the reason; a folder named bun is not Bun', () => {
    const file = command('absent');
    const home = join(work, 'absent-home');
    mkdirSync(join(home, '.bun/bin/bun'), { recursive: true });
    const refused = { exitCode: 127, stdout: '', stderr: `${BUN_NOT_FOUND}\n` };
    expect(run([file], { HOME: home, PATH: CLEAN_PATH })).toEqual(refused);
    expect(run([file], { PATH: CLEAN_PATH })).toEqual(refused);
  });

  test('Bun still takes the file for a built one and does not parse it again', () => {
    // Type syntax tells the two apart: a built file is run as it is, any other is transpiled first.
    const typed = 'const value: string = "transpiled";\nconsole.log(value);\n';
    const built = run([process.execPath, command('built.ts', typed)], {
      PATH: CLEAN_PATH,
    });
    expect(built.exitCode).not.toBe(0);
    expect(built.stderr).toContain('SyntaxError');

    const marked = join(work, 'moved-mark.ts');
    writeFileSync(marked, `#!/bin/sh\n":" //; exit 0\n// @bun\n${typed}`);
    expect(run([process.execPath, marked], { PATH: CLEAN_PATH }).stdout).toBe(
      'transpiled\n',
    );
  });

  test('replaces only the head Bun writes', () => {
    const expected = `${runtimeHeader()}code();\n`;
    expect(withRuntimeHeader('#!/usr/bin/env bun\n// @bun\ncode();\n')).toBe(expected);
    expect(withRuntimeHeader('// @bun\ncode();\n')).toBe(expected);
    for (const other of [
      'code();\n',
      '#!/usr/bin/env bun\ncode();\n',
      '// @bun @bytecode\n',
    ])
      expect(() => withRuntimeHeader(other)).toThrow('does not begin with "// @bun"');
  });
});
