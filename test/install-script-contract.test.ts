import { afterAll, beforeEach, describe, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import {
  chmodSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import { ProductInstallReportSchema } from 'stitchkit/products';
import { LOCK_FILE } from '../scripts/installer/lock.ts';
import type { ProcessRunner } from '../scripts/installer/process.ts';
import { runProcess } from '../scripts/installer/process.ts';
import {
  briefOf,
  type InstallStand,
  installStand,
  invokeInstallerDirect,
  leftovers,
  modeOf,
  type Release,
  release,
  resealed,
} from './install-stand.ts';

/** What an updater may rely on: options, refusals and their codes, and services after an upgrade. */
describe('installer contract', () => {
  const s: InstallStand = installStand();
  let index = 0;
  let prefix = '';
  let configDir = '';
  afterAll(() => s.close());
  beforeEach(() => {
    index += 1;
    prefix = join(s.work, `prefix-${index}`);
    configDir = join(s.work, `config-${index}`);
    mkdirSync(configDir);
  });

  const configure = (brief: string | null, file = 'node.json') => {
    writeFileSync(join(configDir, file), '{}');
    if (brief !== null) writeFileSync(join(configDir, 'brief.json'), brief);
  };
  const folderOf = (published: Release): string => {
    const folder = join(s.work, `set-${index}`);
    mkdirSync(folder);
    for (const [name, bytes] of Object.entries(published.files))
      writeFileSync(join(folder, name), bytes);
    return folder;
  };
  const run = async (...args: string[]) => {
    const result = await s.run(prefix, { STITCHWIRE_CONFIG_DIR: configDir }, [
      '--json',
      ...args,
    ]);
    // Whatever a successful run did, its last line is the report every Stitch installer gives.
    if (result.exitCode === 0)
      ProductInstallReportSchema.parse(
        JSON.parse(result.stdout.trim().split('\n').at(-1) ?? ''),
      );
    return result;
  };

  test('--from installs and upgrades from a folder without a request', async () => {
    const first = await run('--from', folderOf(release('0.99.1')));
    expect({ code: first.exitCode, ...JSON.parse(first.stdout) }).toMatchObject({
      code: 0,
      action: 'installed',
      fromVersion: null,
      toVersion: '0.99.1',
    });
    index += 1000;
    const next = await run('--from', folderOf(release('0.99.2')), '--version', '0.99.2');
    expect(JSON.parse(next.stdout)).toMatchObject({
      action: 'updated',
      fromVersion: '0.99.1',
      toVersion: '0.99.2',
    });
    expect(s.requests).toEqual([]);
    expect(s.installed(prefix).binary).toBe(release('0.99.2').binary);
  });

  test('a folder is held to the signature, the checksums and plain files, each with code 3', async () => {
    const good = release('0.99.1');
    const folder = folderOf(good);
    const file = `stitchwire-${good.version}`;
    const damage: Record<string, () => void> = {
      'invalid release checksum signature': () =>
        writeFileSync(join(folder, 'SHA256SUMS.sig'), Buffer.alloc(64)),
      'cannot fetch release checksum signature': () =>
        rmSync(join(folder, 'SHA256SUMS.sig')),
      'checksum mismatch': () => writeFileSync(join(folder, file), 'planted'),
      'cannot be opened as a regular file': () => {
        rmSync(join(folder, file));
        writeFileSync(join(s.work, 'elsewhere'), good.binary);
        symlinkSync(join(s.work, 'elsewhere'), join(folder, file));
      },
    };
    for (const [reason, break_] of Object.entries(damage)) {
      break_();
      const refused = await run('--from', folder);
      expect({ reason, code: refused.exitCode, stdout: refused.stdout }).toEqual({
        reason,
        code: 3,
        stdout: '',
      });
      expect(refused.stderr).toContain(reason);
      expect(s.installed(prefix).binary).toBeNull();
      for (const [name, bytes] of Object.entries(good.files)) {
        rmSync(join(folder, name), { force: true });
        writeFileSync(join(folder, name), bytes);
      }
    }
    expect((await run('--from', folder)).exitCode).toBe(0);
  });

  test('every file of a folder is held to the signed list, also one this machine does not install', async () => {
    const good = release('0.99.1');
    const folder = folderOf(good);
    const listed = Object.entries(good.files)
      .map(([path, bytes]) => ({ name: path.replace(/^\//, ''), bytes }))
      .filter(({ name }) => !name.startsWith('SHA256SUMS'));
    expect(listed.map(({ name }) => name)).toContain(
      `stitchwire-client-${good.version}.tgz`,
    );
    for (const { name, bytes } of listed) {
      writeFileSync(
        join(folder, name),
        Buffer.concat([Buffer.from(bytes), Buffer.from('\n')]),
      );
      const refused = await run('--from', folder);
      expect({ name, code: refused.exitCode }).toEqual({ name, code: 3 });
      expect(refused.stderr).toContain(`${name} checksum mismatch`);
      rmSync(join(folder, name));
      expect({ name, code: (await run('--from', folder)).exitCode }).toEqual({
        name,
        code: 3,
      });
      writeFileSync(join(folder, name), bytes);
    }
    expect(s.installed(prefix).binary).toBeNull();
    expect((await run('--from', folder)).exitCode).toBe(0);
  });

  test('never downgrades, repeats as a noop, and refuses the retired environment pin', async () => {
    s.published = release('0.99.2');
    expect((await run()).exitCode).toBe(0);
    const again = await run();
    expect(JSON.parse(again.stdout)).toMatchObject({
      action: 'noop',
      fromVersion: '0.99.2',
      toVersion: '0.99.2',
    });
    s.published = release('0.99.1');
    const older = await run('--version', '0.99.1');
    expect(older.exitCode).toBe(2);
    expect(older.stderr).toContain('0.99.2 is installed and is newer than 0.99.1');
    expect(s.installed(prefix).binary).toBe(release('0.99.2').binary);
    const pinned = await s.run(prefix, { STITCHWIRE_VERSION: '0.99.1' });
    expect(pinned.exitCode).toBe(1);
    expect(pinned.stderr).toContain('pass --version');
  });

  test('a repair keeps the version: noop, with the change stated beside it', async () => {
    s.published = release('0.99.2');
    expect((await run()).exitCode).toBe(0);
    chmodSync(join(prefix, 'bin/stitchwire'), 0o700);
    const repaired = await run();
    expect(JSON.parse(repaired.stdout)).toMatchObject({
      action: 'noop',
      fromVersion: '0.99.2',
      toVersion: '0.99.2',
      changed: true,
    });
    expect(modeOf(join(prefix, 'bin/stitchwire'))).toBe(0o755);
  });

  test('an unsupported machine and a Bun older than the release needs are refused with code 2', async () => {
    s.published = release('0.99.1');
    for (const machine of [{ platform: 'win32' }, { arch: 'ia32' }])
      expect((await invokeInstallerDirect(s, { prefix, ...machine })).exitCode).toBe(2);
    const needs = (entry: object) =>
      resealed(release('0.99.1'), (text) =>
        JSON.stringify({ ...JSON.parse(text), requires: [entry] }),
      );
    s.published = needs({ tool: 'bun', version: '999.0.0' });
    const old = await run();
    expect(old.exitCode).toBe(2);
    expect(old.stderr).toContain('needs Bun 999.0.0 or newer');
    s.published = needs({ tool: 'another-tool', version: '1.0.0' });
    expect((await run()).exitCode).toBe(3);
    expect(s.installed(prefix).binary).toBeNull();
  });

  test('a release with another manifest edition or of another product is refused with code 3', async () => {
    const changed = (fields: object) =>
      resealed(release('0.99.1'), (text) =>
        JSON.stringify({ ...JSON.parse(text), ...fields }),
      );
    for (const [fields, reason] of [
      [
        { schema: 4, candidate: { version: '0.99.1' } },
        'installs with the install.sh published beside it',
      ],
      [{ tool: 'another-tool' }, 'not of a stitchwire release'],
    ] as const) {
      s.published = changed(fields);
      const refused = await run();
      expect({ reason, code: refused.exitCode }).toEqual({ reason, code: 3 });
      expect(refused.stderr).toContain(reason);
      expect(s.installed(prefix).binary).toBeNull();
    }
  });

  test('of two installations into one prefix at once, one is refused with code 2', async () => {
    s.published = release('0.99.1');
    const results = await Promise.all([run(), run()]);
    // Either both overlapped and one was refused, or the first had already finished: never two writers.
    const codes = results.map((result) => result.exitCode).sort();
    expect([
      [0, 0],
      [0, 2],
    ]).toContainEqual(codes);
    expect(s.installed(prefix).binary).toBe(s.published.binary);
  });

  test('a live lock refuses, while the lock of a dead process or of a reused pid is taken over', async () => {
    s.published = release('0.99.1');
    mkdirSync(prefix);
    const lock = join(prefix, LOCK_FILE);
    const held = JSON.stringify({ pid: process.pid, started: '' });
    writeFileSync(lock, held);
    const refused = await run();
    expect(refused.exitCode).toBe(2);
    expect(refused.stderr).toContain(`is running (pid ${process.pid})`);
    expect(readFileSync(lock, 'utf8')).toBe(held);
    expect(s.requests).toEqual([]);

    const gone = Bun.spawn(['true']);
    await gone.exited;
    for (const owner of [
      { pid: gone.pid, started: '' },
      { pid: process.pid, started: 'Thu Jan  1 00:00:00 1970' },
    ]) {
      writeFileSync(lock, JSON.stringify(owner));
      expect({ owner, code: (await run()).exitCode }).toEqual({ owner, code: 0 });
      expect(await Bun.file(lock).exists()).toBe(false);
    }
  });

  test('a dead lock is replaced only under the claim on it, and a dead claim does not stand in the way', async () => {
    s.published = release('0.99.1');
    mkdirSync(prefix);
    const lock = join(prefix, LOCK_FILE);
    const gone = Bun.spawn(['true']);
    await gone.exited;
    const dead = JSON.stringify({ pid: gone.pid, started: '', run: 'killed' });
    const claim = `${lock}.claim.${createHash('sha256').update(dead).digest('hex').slice(0, 16)}`;
    writeFileSync(lock, dead);

    // A rival is taking this lock over right now: its lock must not be touched under its hands.
    writeFileSync(claim, JSON.stringify({ pid: process.pid, started: '', run: 'rival' }));
    expect((await run()).exitCode).toBe(2);
    expect(readFileSync(lock, 'utf8')).toBe(dead);

    // The rival was killed in the middle of the takeover.
    writeFileSync(claim, JSON.stringify({ pid: gone.pid, started: '', run: 'rival' }));
    expect((await run()).exitCode).toBe(0);
    expect(readdirSync(prefix).filter((name) => name.startsWith(LOCK_FILE))).toEqual([]);
  });

  test('a node is not upgraded above its oldest broker, nor while a broker is silent', async () => {
    s.published = release('0.99.1');
    expect((await run()).exitCode).toBe(0);
    s.published = release('0.99.3');
    const refusals: Array<[string | null, string]> = [
      [briefOf({ brokers: ['0.99.3', '0.99.2'] }), 'the highest version is 0.99.2'],
      [briefOf({ brokers: ['0.99.3', null] }), 'not upgrading to 0.99.3'],
      [briefOf({ brokers: [] }), 'not upgrading to 0.99.3'],
      ['{}', 'cannot say which version'],
      [null, 'cannot say which version'],
    ];
    for (const [brief, reason] of refusals) {
      rmSync(join(configDir, 'brief.json'), { force: true });
      configure(brief);
      const refused = await run();
      expect({ brief, code: refused.exitCode }).toEqual({ brief, code: 2 });
      expect(refused.stderr).toContain(reason);
      expect(s.installed(prefix).binary).toBe(release('0.99.1').binary);
      expect(leftovers(prefix)).toEqual([]);
    }
    configure(briefOf({ brokers: ['0.99.3', '0.99.4'] }));
    expect(JSON.parse((await run()).stdout)).toMatchObject({
      action: 'updated',
      toVersion: '0.99.3',
    });
  });

  test('the machine of a broker is upgraded by whoever runs the installer there', async () => {
    s.published = release('0.99.1');
    expect((await run()).exitCode).toBe(0);
    const daemons = [
      { role: 'broker' as const, running: true, version: '0.99.1', connected: null },
    ];
    configure(briefOf({ brokers: ['0.99.1'], daemons }), 'broker.json');
    s.published = release('0.99.2');
    const upgraded = await run();
    expect(upgraded.exitCode).toBe(0);
    expect(JSON.parse(upgraded.stdout).warnings).toContain(
      'the running broker is no service this installer can restart: restart it to run 0.99.2',
    );
  });

  /** A machine whose supervisor runs the installed file; each restart leaves the daemon on `after`. */
  function supervised(
    platform: 'darwin' | 'linux',
    after: (restarts: number) => { version: string; connected: boolean },
    options: { restartCode?: number; inside?: boolean } = {},
  ) {
    const runtime = join(prefix, 'bin/stitchwire');
    const line = `/opt/bun ${runtime} agent --config /etc/node.json`;
    const restarts: string[] = [];
    const pid = options.inside ? process.ppid : 4242;
    const answers = (stdout: string, exitCode = 0) => ({
      exitCode,
      signalCode: null,
      stdout,
      stderr: exitCode === 0 ? '' : 'denied',
      timedOut: false,
      aborted: false,
    });
    const daemon = (state: { version: string; connected: boolean }) =>
      briefOf({
        brokers: ['0.99.9'],
        daemons: [{ role: 'node', running: true, ...state }],
      });
    configure(daemon({ version: '0.99.1', connected: true }));
    const runner: ProcessRunner = async (argv, runOptions) => {
      const command = argv.join(' ');
      if (argv[0] === 'ps')
        return answers(
          `${process.pid} ${process.ppid} bun test\n${process.ppid} 1 sh\n${pid} 1 ${line}\n77 1 vi ${runtime}\n`,
        );
      if (command === 'launchctl list')
        return answers(
          `PID\tStatus\tLabel\n${pid}\t0\tcom.example.any-name\n77\t0\tother\n`,
        );
      if (argv[0] === 'systemctl' && argv.includes('show'))
        return argv.includes('--user')
          ? answers(
              [
                `Id=any-name.service\nActiveState=active\nExecStart={ path=/opt/bun ; argv[]=${line} ; pid=1 }`,
                `Id=stopped.service\nActiveState=inactive\nExecStart={ path=/opt/bun ; argv[]=${line} ; pid=0 }`,
                `Id=other.service\nActiveState=active\nExecStart={ path=/opt/bun ; argv[]=/opt/bun ${runtime}-old agent ; }`,
              ].join('\n\n'),
            )
          : answers('');
      if (command.includes('restart') || command.includes('kickstart')) {
        restarts.push(command);
        writeFileSync(join(configDir, 'brief.json'), daemon(after(restarts.length)));
        return answers('', options.restartCode);
      }
      return runProcess(argv, runOptions);
    };
    const upgrade = () =>
      invokeInstallerDirect(s, {
        prefix,
        platform,
        args: ['--json'],
        env: { STITCHWIRE_CONFIG_DIR: configDir },
        deps: { runner, confirmDeadlineMs: 0 },
      });
    return { restarts, upgrade };
  }

  const restartOf = {
    darwin: `launchctl kickstart -k ${process.getuid?.() === 0 ? 'system' : `gui/${process.getuid?.()}`}/com.example.any-name`,
    linux: 'systemctl --user --no-ask-password restart any-name.service',
  };

  for (const platform of ['darwin', 'linux'] as const) {
    test(`${platform}: the service that runs the installed file is restarted and proved, whatever its name`, async () => {
      s.published = release('0.99.1');
      expect((await invokeInstallerDirect(s, { prefix, platform })).exitCode).toBe(0);
      s.published = release('0.99.2');
      const { restarts, upgrade } = supervised(platform, () => ({
        version: '0.99.2',
        connected: true,
      }));
      const upgraded = await upgrade();
      expect({ code: upgraded.exitCode, stderr: upgraded.stderr }).toMatchObject({
        code: 0,
      });
      expect(restarts).toEqual([restartOf[platform]]);
      expect(JSON.parse(upgraded.stdout)).toMatchObject({
        action: 'updated',
        restarted: [platform === 'darwin' ? 'com.example.any-name' : 'any-name.service'],
      });
      expect((await upgrade()).exitCode).toBe(0);
      expect(restarts).toHaveLength(1);
    });

    test(`${platform}: an upgrade the service does not confirm puts the previous files and service back`, async () => {
      s.published = release('0.99.1');
      expect((await invokeInstallerDirect(s, { prefix, platform })).exitCode).toBe(0);
      s.published = release('0.99.2');
      for (const [state, restartCode, reason] of [
        [{ version: '0.99.1', connected: true }, 0, 'still runs 0.99.1'],
        [{ version: '0.99.2', connected: false }, 0, 'did not reconnect to a broker'],
        [{ version: '0.99.2', connected: true }, 1, 'cannot restart'],
      ] as const) {
        const { restarts, upgrade } = supervised(platform, () => state, { restartCode });
        const failed = await upgrade();
        expect({ reason, code: failed.exitCode, stdout: failed.stdout }).toEqual({
          reason,
          code: 1,
          stdout: '',
        });
        // An application shows the last line as it is: the reason, after everything the rollback says.
        const last = failed.stderr.trim().split('\n').at(-1);
        expect(last).toContain(reason);
        expect(last).not.toContain('stitchwire-install:');
        expect(restarts).toEqual([restartOf[platform], restartOf[platform]]);
        expect(s.installed(prefix).binary).toBe(release('0.99.1').binary);
        expect(leftovers(prefix)).toEqual([]);
      }
    });
  }

  test('an installer that runs inside the service it would restart is refused before any change', async () => {
    s.published = release('0.99.1');
    expect(
      (await invokeInstallerDirect(s, { prefix, platform: 'darwin' })).exitCode,
    ).toBe(0);
    s.published = release('0.99.2');
    const { restarts, upgrade } = supervised(
      'darwin',
      () => ({ version: '0.99.2', connected: true }),
      {
        inside: true,
      },
    );
    const refused = await upgrade();
    expect(refused.exitCode).toBe(2);
    expect(refused.stderr).toContain('runs inside com.example.any-name');
    expect(restarts).toEqual([]);
    expect(s.installed(prefix).binary).toBe(release('0.99.1').binary);
  });
});
