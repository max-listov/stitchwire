import { afterEach, beforeEach, describe, expect, test } from 'bun:test';
import {
  existsSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import { readLaunchdPlist } from 'stitchkit/service-host';
import type { ServiceObstacle } from '../packages/runtime/src/macos/service.ts';
import { macosServiceStand, TEAM } from './macos-service-stand.ts';

describe.if(process.platform === 'darwin')('the node as a macOS service', () => {
  let s: ReturnType<typeof macosServiceStand>;
  beforeEach(() => {
    s = macosServiceStand();
  });
  afterEach(() => s.close());

  const appPath = () => join(s.home, '.local/libexec/StitchWire Service.app');
  const launcher = () => join(appPath(), 'Contents/MacOS/stitchwire-launcher');
  const programs = () => join(s.home, '.local/libexec/com.stitchwire.agent.programs');
  const program = () => join(programs(), 'stitchwire-service');
  const earlierApp = () => join(s.home, 'Applications/StitchWire.app');
  const install = async (...how: Parameters<typeof s.service>) =>
    (await s.service(...how)).install();

  /** What a release up to 0.66 left on the machine, running. */
  async function earlierInstallation(): Promise<string> {
    const app = s.app(join(s.home, 'Applications'), 'StitchWire.app', {
      version: '0.66.1',
      program: 'stitchwire-launcher',
    });
    s.mac.registered.set(app, 'com.stitchwire.app');
    const started = join(app, 'Contents/MacOS/stitchwire-launcher');
    await s.runs([started, s.bun, s.command, 'agent', '--config', s.config]);
    return started;
  }

  /** What releases 0.66 and 0.67 left: the app in its place, and the agent run by Bun. */
  async function bunInstallation(): Promise<string> {
    const app = s.app(join(s.home, '.local/libexec'), 'StitchWire Service.app', {
      version: '0.67.2',
      program: 'StitchWireService',
    });
    const started = join(app, 'Contents/MacOS/StitchWireService');
    await s.runs([started, s.bun, s.command, 'agent', '--config', s.config]);
    return started;
  }

  /** What the launchd template of those releases left without a signed app, running. */
  async function bareInstallation(bun = s.bun): Promise<string> {
    await s.runs([bun, s.command, 'agent', '--config', s.config]);
    return bun;
  }

  test('a first installation places the app out of the list of programs and starts the agent through it', async () => {
    const service = await s.service();
    expect(await service.status()).toMatchObject({ installed: false, running: false });
    expect(await service.install()).toMatchObject({ action: 'installed' });
    expect(await readLaunchdPlist({ path: s.plistPath })).toMatchObject({
      ProgramArguments: [launcher(), program(), 'agent', '--config', s.config],
      EnvironmentVariables: {
        STITCHWIRE_BUN: s.bun,
      },
      AssociatedBundleIdentifiers: ['com.stitchwire.app'],
      WorkingDirectory: '/',
      Umask: 0o077,
      ProcessType: 'Interactive',
      KeepAlive: true,
      RunAtLoad: true,
    });
    expect(await service.status()).toMatchObject({
      ...{ installed: true, running: true, unfinished: false, remark: null },
      log: join(s.home, '.local/state/stitchwire/agent.log'),
    });
    expect(await service.isCurrent()).toBe(true);
    // One file under the name of every process, none of them Bun.
    const names = readdirSync(programs()).sort();
    expect(names).toEqual(['stitchwire-guard', 'stitchwire-service']);
    expect(new Set(names.map((name) => statSync(join(programs(), name)).ino)).size).toBe(
      1,
    );
    // The same again changes nothing.
    expect(await install()).toMatchObject({ action: 'unchanged' });
    expect(s.mac.starts).toEqual([launcher()]);
  });

  test('a service of an earlier release is moved, and its app leaves the list of programs', async () => {
    const before = await earlierInstallation();
    const service = await s.service();
    expect((await service.status()).remark).toContain('earlier place');
    expect(await service.isCurrent()).toBe(false);
    expect(await service.install()).toMatchObject({ action: 'updated' });
    expect(s.mac.starts).toEqual([before, launcher()]);
    expect(existsSync(earlierApp())).toBe(false);
    expect([...s.mac.registered.keys()]).toEqual([appPath()]);
  });

  test('the earlier app stays while another job runs from it, and the next call removes it', async () => {
    const started = await earlierInstallation();
    const other = join(s.home, 'Library/LaunchAgents/com.example.other.plist');
    await s.runs([started, '/bun', '/task.ts'], other);
    await install();
    expect(existsSync(earlierApp())).toBe(true);
    await s.runs([launcher(), '/bun', '/task.ts'], other);
    expect(await install()).toMatchObject({ action: 'unchanged' });
    expect(existsSync(earlierApp())).toBe(false);
  });

  test('a service that ran through Bun without an app is moved, and its commands keep that Bun', async () => {
    const other = join(s.root, 'elsewhere/bun');
    await Bun.write(other, 'bun');
    s.mac.sign(other, { identifier: 'bun', team: '7FRXF46ZSN' });
    const bun = await bareInstallation(other);
    expect(await install()).toMatchObject({ action: 'updated' });
    expect(s.mac.starts).toEqual([bun, launcher()]);
    expect(await readLaunchdPlist({ path: s.plistPath })).toMatchObject({
      EnvironmentVariables: { STITCHWIRE_BUN: other },
    });
    expect(existsSync(bun)).toBe(true);
  });

  test.each([
    ['its app', earlierInstallation],
    ['Bun in its app', bunInstallation],
    ['Bun alone', () => bareInstallation()],
  ])(
    'a moved service that does not answer gives way to the earlier one with %s, as it was',
    async (_, arrange) => {
      const before = await arrange();
      const apps = [existsSync(earlierApp()), existsSync(appPath())];
      const definition = readFileSync(s.plistPath, 'utf8');
      s.answer = (job) => (job?.program === before ? '0.66.1' : null);
      await expect(install()).rejects.toThrow(
        'The earlier service is in its place again',
      );
      expect(s.mac.job?.program).toBe(before);
      expect(readFileSync(s.plistPath, 'utf8')).toBe(definition);
      expect([existsSync(earlierApp()), existsSync(appPath())]).toEqual(apps);
      expect(existsSync(program())).toBe(false);
      // The app that stands again is the one that was there, with the launcher it had.
      expect(existsSync(before)).toBe(true);
      expect(
        readdirSync(join(appPath(), '../')).filter((n) => /previous|before/.test(n)),
      ).toEqual([]);
    },
  );

  test('an update in its place that does not answer gives way to the program that ran', async () => {
    await install();
    const running = () => readFileSync(program(), 'utf8');
    s.answer = () => (running() === 'program 1.0.0' ? '1.0.0' : null);
    await expect(install('1.0.1')).rejects.toThrow(
      'The earlier service is in its place again',
    );
    expect(running()).toBe('program 1.0.0');
    expect(readdirSync(programs()).length).toBe(2);
    expect(await (await s.service()).isCurrent()).toBe(true);
    expect(s.mac.job?.program).toBe(launcher());

    s.answer = () => running().replace('program ', '');
    expect(await (await s.service('1.0.1')).isCurrent()).toBe(false);
    expect(await install('1.0.1')).toMatchObject({ action: 'updated' });
    expect(await (await s.service('1.0.1')).isCurrent()).toBe(true);
    // The release before returns the same way it came.
    expect(await install('1.0.0')).toMatchObject({ action: 'updated' });
    expect(running()).toBe('program 1.0.0');
  });

  test('a node that was on the wire and does not come back to it gives way too', async () => {
    await install();
    s.answer = () => readFileSync(program(), 'utf8').replace('program ', '');
    s.mac.started = () => {
      s.connected = s.answer(s.mac.job) === '1.0.0';
    };
    await expect(install('1.0.1')).rejects.toThrow('did not reconnect to a broker');
    expect(readFileSync(program(), 'utf8')).toBe('program 1.0.0');
  });

  test.each(['nothing', 'the program of another team', 'another program of the team'])(
    'an app with %s beside it changes nothing',
    async (beside) => {
      await install();
      const release = s.released('1.0.1');
      const file = join(release, 'stitchwire');
      if (beside === 'nothing') rmSync(file);
      else if (beside === 'the program of another team')
        s.signedProgram(file, 'foreign', 'OTHER12345');
      else s.signedProgram(file, 'foreign', TEAM, 'com.example.other');
      await expect(install('1.0.1', { release })).rejects.toThrow();
      expect(s.mac.starts.length).toBe(1);
      expect(readFileSync(program(), 'utf8')).toBe('program 1.0.0');
    },
  );

  describe('the machine is left as it is', () => {
    const cases: {
      name: string;
      reason: ServiceObstacle['reason'];
      detail: string;
      arrange: () => Promise<unknown>;
    }[] = [
      {
        name: 'when the job runs the runtime of another installation through Bun',
        reason: 'foreign-service',
        detail: '/other/bin/stitchwire',
        arrange: async () => {
          const started = await bunInstallation();
          await s.runs([started, s.bun, '/other/bin/stitchwire', 'agent']);
        },
      },
      {
        name: 'when the job starts a program of its own',
        reason: 'foreign-service',
        detail: '/usr/local/bin/other',
        arrange: () => s.runs(['/usr/local/bin/other', s.command, 'agent']),
      },
      {
        name: 'when the Bun the job starts is not the one of its authors',
        reason: 'foreign-service',
        detail: '.bun/bin/bun',
        arrange: async () => {
          s.mac.sign(s.bun, { identifier: 'bun', team: 'OTHER12345' });
          await bareInstallation();
        },
      },
      {
        name: 'when an agent runs without the job',
        reason: 'runs-elsewhere',
        detail: 'already runs',
        arrange: async () => {
          s.answer = () => '1.0.0';
        },
      },
    ];
    for (const { name, reason, detail, arrange } of cases)
      test(name, async () => {
        await arrange();
        const now = () => ({
          starts: [...s.mac.starts],
          app: existsSync(appPath()),
          pid: s.mac.job?.pid,
        });
        const before = now();
        await expect(install('1.0.1')).rejects.toMatchObject({
          reason,
          message: expect.stringContaining(detail),
        });
        expect(now()).toEqual(before);
      });

    test('when the running service belongs to another developer', async () => {
      const started = await earlierInstallation();
      const release = s.released('1.0.0', 'OTHER12345');
      await expect(install('1.0.0', { release })).rejects.toMatchObject({
        reason: 'foreign-service',
      });
      expect(s.mac.job?.program).toBe(started);
      expect(existsSync(appPath())).toBe(false);
    });

    test('when the home directory is not the one of the account', async () => {
      const service = await s.service('1.0.0', { adapter: undefined, runner: undefined });
      expect(await service.status()).toMatchObject({ installed: false, running: false });
      expect(await service.isCurrent()).toBe(false);
      await expect(service.install()).rejects.toMatchObject({ reason: 'foreign-home' });
      expect(existsSync(appPath())).toBe(false);
    });
  });

  test('a damaged app or program is replaced by the next installation', async () => {
    await install();
    const service = await s.service();
    writeFileSync(launcher(), 'damaged');
    expect(await service.isCurrent()).toBe(false);
    expect(await service.install()).toMatchObject({ action: 'updated' });
    expect(await service.isCurrent()).toBe(true);
    rmSync(program());
    expect(await service.isCurrent()).toBe(false);
    expect(await service.install()).toMatchObject({ action: 'updated' });
    expect(await service.isCurrent()).toBe(true);
  });

  test('uninstall removes the service and its app and keeps the configuration', async () => {
    await install();
    const service = await s.service();
    expect(await service.uninstall()).toBe(true);
    expect(s.mac.job).toBeUndefined();
    expect(existsSync(programs())).toBe(false);
    expect([s.plistPath, appPath(), s.config].map((path) => existsSync(path))).toEqual([
      false,
      false,
      true,
    ]);
    expect(await service.uninstall()).toBe(false);
  });
});
