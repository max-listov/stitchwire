import { expect, test } from 'bun:test';
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import * as surface from '../packages/client/src/connect.ts';
import { type ConnectMachine, connectMachines } from '../packages/client/src/connect.ts';
import { PROCESS_START_CEILING_MS } from './support.ts';

const entry = resolve(import.meta.dir, '../packages/runtime/src/cli/main.ts');

/** A machine reached the way SSH reaches one: `bash -s` with the script on stdin and a home of its own. */
function shellMachine(name: string, home: string): ConnectMachine {
  return {
    name,
    async run({ script, signal, onOutput }) {
      const child = Bun.spawn(['bash', '-s'], {
        ...{
          stdin: new TextEncoder().encode(script),
          stdout: 'pipe',
          stderr: 'ignore',
          signal,
        },
        env: { PATH: process.env.PATH, HOME: home },
      });
      for await (const chunk of child.stdout) onOutput(chunk, 'stdout');
      return { exitCode: await child.exited };
    },
  };
}

test('the connect entry of the SDK exports exactly its documented names', () => {
  expect(Object.keys(surface).sort()).toEqual([
    'ConnectAccessSchema',
    'ConnectCodeSchema',
    'connectMachines',
  ]);
});

test(
  'a machine without StitchWire, with an old one and with one that is not installed says so, and nothing is written',
  async () => {
    const root = mkdtempSync(join(tmpdir(), 'wire-connect-'));
    const homes = Object.fromEntries(
      ['none', 'old', 'cut', 'source'].map((name) => {
        const home = join(root, name);
        mkdirSync(join(home, '.local/bin'), { recursive: true });
        return [name, home];
      }),
    );
    const command = (home: string, text: string) => {
      const file = join(home, '.local/bin/stitchwire');
      writeFileSync(file, `#!/bin/sh\n${text}\n`);
      chmodSync(file, 0o755);
    };
    command(homes.old ?? '', 'echo "unknown command: $1" >&2; exit 1');
    command(homes.cut ?? '', 'exit 255');
    command(homes.source ?? '', `exec "${process.execPath}" "${entry}" "$@"`);
    try {
      const machine = (name: string) => shellMachine(name, homes[name] ?? '');
      const outcome = await connectMachines({
        here: machine('none'),
        others: [machine('old'), machine('cut'), machine('source')],
      });
      expect(outcome.status).toBe('incomplete');
      const said = Object.fromEntries(
        outcome.machines.map((machine) => [
          machine.name,
          machine.status === 'failed' ? machine.failure : null,
        ]),
      );
      expect(said.none).toEqual({
        code: 'not-installed',
        reason: 'StitchWire is not installed there.',
      });
      expect(said.old).toMatchObject({ code: 'not-installed' });
      expect(said.old?.reason).toContain('Update it');
      expect(said.cut).toMatchObject({ code: 'machine-unavailable' });
      expect(said.source).toMatchObject({ code: 'failed' });
      expect(said.source?.reason).toContain('install.sh');
      for (const home of Object.values(homes))
        expect(existsSync(join(home, '.config'))).toBe(false);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  },
  PROCESS_START_CEILING_MS,
);

test('a call that cannot be right is refused before a machine is asked', async () => {
  const silent = (name: string): ConnectMachine => ({
    name,
    run: () => Promise.reject(new Error('it was asked')),
  });
  const reasonOf = async (options: Parameters<typeof connectMachines>[0]) => {
    const { machines } = await connectMachines(options);
    const codes = machines.map((machine) =>
      machine.status === 'failed' ? machine.failure.code : machine.status,
    );
    return [...new Set<string>(codes)];
  };
  const here = silent('mac');
  const invalid = ['invalid-request'];
  expect(await reasonOf({ here, others: [] })).toEqual(invalid);
  expect(await reasonOf({ here, others: [silent('mac')] })).toEqual(invalid);
  expect(await reasonOf({ here, others: [silent('My Mac')] })).toEqual(invalid);
  const others = [{ ...silent('server'), addresses: ['host; rm'] }];
  expect(await reasonOf({ here, others })).toEqual(invalid);
  const access = { commands: { app: { bin: 'app' } } };
  expect(await reasonOf({ here, others: [silent('server')], access })).toEqual(invalid);
  // The control: a right call asks, and says why it got no answer.
  expect(await reasonOf({ here, others: [silent('server')] })).toEqual([
    'machine-unavailable',
  ]);
  const signal = AbortSignal.abort();
  expect(await reasonOf({ here, others: [silent('server')], signal })).toEqual([
    'cancelled',
  ]);
});
