import { afterEach, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { installedFolders } from '../packages/runtime/src/config/installed-folders.ts';

/** A machine whose services were installed with folders of their own, before the machine folders. */

const roots: string[] = [];
afterEach(() => {
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

function machine() {
  const root = mkdtempSync(join(tmpdir(), 'stitchwire-installed-'));
  roots.push(root);
  const at = (name: string) => join(root, name);
  for (const name of ['etc', 'units', 'own']) mkdirSync(at(name));
  const file = (name: string, text = '{}') => writeFileSync(at(name), text);
  const unit = (role: 'agent' | 'broker', command: string, more = '') =>
    file(
      `units/stitchwire-${role}.service`,
      `[Unit]\nDescription=StitchWire ${role}\n\n[Service]\nType=exec\n${more}ExecStart=${command}\nRestart=always\n`,
    );
  const read = () =>
    installedFolders({
      defaultConfig: at('etc'),
      unitDirectory: at('units'),
      home: at('home'),
    });
  return { at, file, unit, read };
}

test('the folder of the installed agent is taken while the default one is empty', () => {
  const { at, file, unit, read } = machine();
  file('own/node.json');
  unit(
    'agent',
    `/opt/bin/stitchwire-agent agent --config ${at('own/node.json')}`,
    `Environment="STITCHWIRE_STATE_DIR=${at('state')}"\n`,
  );
  expect(read()).toEqual({ config: at('own'), state: at('state') });
});

test('a unit that names no state folder leaves the default one', () => {
  const { at, file, unit, read } = machine();
  file('own/broker.json');
  unit('broker', `/opt/bin/stitchwire-broker broker --config ${at('own/broker.json')}`);
  expect(read()).toEqual({ config: at('own') });
});

test('a configuration in the default folder wins, whichever half it is of', () => {
  for (const name of ['node.json', 'broker.json']) {
    const { at, file, unit, read } = machine();
    file('own/node.json');
    unit('agent', `/opt/bin/stitchwire-agent agent --config ${at('own/node.json')}`);
    expect(read()).toEqual({ config: at('own') });
    file(`etc/${name}`);
    expect(read()).toBeNull();
  }
});

test('nothing is guessed from a machine without services, a missing file, another name or an unknown setting', () => {
  const { at, file, unit, read } = machine();
  expect(read()).toBeNull();
  const own = `/opt/bin/stitchwire-agent agent --config ${at('own/node.json')}`;
  unit('agent', own);
  expect(read()).toBeNull();
  file('own/node.json');
  expect(read()).toEqual({ config: at('own') });
  file('own/other.json');
  unit('agent', `/opt/bin/stitchwire-agent agent --config ${at('own/other.json')}`);
  expect(read()).toBeNull();
  unit('agent', '/opt/bin/stitchwire-agent agent');
  expect(read()).toBeNull();
  unit('agent', own, 'CPUQuota=20%%\n');
  expect(read()).toBeNull();
});
