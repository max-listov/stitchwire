import { afterEach, beforeEach, describe, expect, test } from 'bun:test';
import { existsSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { readLaunchdPlist } from 'stitchkit/service-host';
import {
  type ServiceObstacle,
  stableBun,
} from '../packages/runtime/src/macos/service.ts';
import { macosServiceStand, TEAM } from './macos-service-stand.ts';

describe.if(process.platform === 'darwin')('the node as a macOS service', () => {
  let s: ReturnType<typeof macosServiceStand>;
  beforeEach(() => {
    s = macosServiceStand();
  });
  afterEach(() => s.close());

  const appPath = () => join(s.home, '.local/libexec/StitchWire Service.app');
  const launcher = () => join(appPath(), 'Contents/MacOS/StitchWireService');
  const earlierApp = () => join(s.home, 'Applications/StitchWire.app');

  /** What a release up to 0.66 left on the machine, running. */
  async function earlierInstallation(): Promise<string> {
    const app = s.app(join(s.home, 'Applications'), 'StitchWire.app', {
      version: '0.66.1',
      program: 'stitchwire-launcher',
    });
    s.signing.registered.add(app);
    const program = join(app, 'Contents/MacOS/stitchwire-launcher');
    await s.runs([program, '/bun', s.runtime, 'agent', '--config', s.config]);
    return program;
  }

  /** What the launchd template of those releases left without a signed app, running. */
  async function bareInstallation(): Promise<string> {
    const bun = join(s.home, '.bun/bin/bun');
    await s.runs([bun, s.runtime, 'agent', '--config', s.config]);
    return bun;
  }

  test('a first installation places the app out of the list of programs and starts the agent through it', async () => {
    s.configure();
    const source = s.released('1.0.0');
    expect(await s.service().status()).toMatchObject({
      app: { version: null, registered: false },
      service: { installed: false, running: false },
      obstacle: null,
    });
    expect(await s.service({ source }).install()).toMatchObject({
      state: 'running',
      action: 'installed',
      app: appPath(),
    });
    expect(await readLaunchdPlist({ path: s.plistPath })).toMatchObject({
      ProgramArguments: [
        launcher(),
        join(s.home, '.bun/bin/bun'),
        s.runtime,
        ...['agent', '--config', s.config],
      ],
      AssociatedBundleIdentifiers: ['com.stitchwire.app'],
      WorkingDirectory: '/',
      Umask: 0o077,
      ProcessType: 'Interactive',
      KeepAlive: true,
      RunAtLoad: true,
    });
    expect(await s.service().status()).toEqual({
      app: { path: appPath(), version: '1.0.0', registered: true },
      service: expect.objectContaining({ running: true, movePending: false }),
      configured: true,
      obstacle: null,
    });
    // The same again changes nothing, with the app of the release or without one.
    expect(await s.service({ source }).install()).toMatchObject({ action: 'unchanged' });
    expect(await s.service().install()).toMatchObject({ action: 'unchanged' });
    expect(s.starts).toEqual([launcher()]);
  });

  test('a service of an earlier release is moved, and its app leaves the list of programs', async () => {
    s.configure();
    const before = await earlierInstallation();
    expect((await s.service().status()).service).toMatchObject({ movePending: true });
    expect(await s.service({ source: s.released('1.0.0') }).install()).toMatchObject({
      state: 'running',
      action: 'updated',
    });
    expect(s.starts).toEqual([before, launcher()]);
    expect(existsSync(earlierApp())).toBe(false);
    expect([...s.signing.registered]).toEqual([appPath()]);
  });

  test('the earlier app stays while another job runs from it, and the next call removes it', async () => {
    s.configure();
    const program = await earlierInstallation();
    const other = join(s.home, 'Library/LaunchAgents/com.example.other.plist');
    await s.runs([program, '/bun', '/task.ts'], other);
    await s.service({ source: s.released('1.0.0') }).install();
    expect(existsSync(earlierApp())).toBe(true);
    await s.runs([launcher(), '/bun', '/task.ts'], other);
    expect(await s.service().install()).toMatchObject({ action: 'unchanged' });
    expect(existsSync(earlierApp())).toBe(false);
  });

  test('a service that ran through Bun without an app is moved', async () => {
    s.configure();
    const bun = await bareInstallation();
    expect((await s.service().status()).service).toMatchObject({ movePending: true });
    expect(await s.service({ source: s.released('1.0.0') }).install()).toMatchObject({
      state: 'running',
      action: 'updated',
    });
    expect(s.starts).toEqual([bun, launcher()]);
    expect(existsSync(bun)).toBe(true);
  });

  test('it is moved also when the service gets the Bun of a package manager', async () => {
    s.configure();
    const bun = await bareInstallation();
    const other = join(s.root, 'bun');
    writeFileSync(other, 'bun', { mode: 0o755 });
    await s.service({ source: s.released('1.0.0'), bun: other }).install();
    expect(s.starts).toEqual([bun, launcher()]);
    expect(s.job?.argv[1]).toBe(other);
  });

  test.each([
    ['its app', earlierInstallation],
    ['Bun alone', bareInstallation],
  ])(
    'a moved service that does not answer gives way to the earlier one with %s, as it was',
    async (_, install) => {
      s.configure();
      const before = await install();
      const apps = existsSync(earlierApp());
      const definition = readFileSync(s.plistPath, 'utf8');
      s.answer = (job) => (job?.argv[0] === before ? '0.66.1' : null);
      await expect(s.service({ source: s.released('1.0.0') }).install()).rejects.toThrow(
        'The earlier service is in its place again',
      );
      expect(s.job?.argv[0]).toBe(before);
      expect(readFileSync(s.plistPath, 'utf8')).toBe(definition);
      expect(existsSync(earlierApp())).toBe(apps);
      expect(existsSync(appPath())).toBe(false);
    },
  );

  test('a replaced runtime restarts the agent under the same app until the new release answers', async () => {
    s.configure();
    await s.service({ source: s.released('1.0.0') }).install();
    const [first] = s.starts;
    s.answer = () => (s.starts.length === 1 ? '1.0.0' : '1.0.1');
    expect(await s.service({ version: '1.0.1' }).install()).toMatchObject({
      action: 'updated',
    });
    expect(s.starts).toEqual([first ?? '', launcher()]);
  });

  test('without a node configuration only the app is placed; the service follows once there is one', async () => {
    const source = s.released('1.0.0');
    expect(await s.service({ source }).install()).toEqual({
      state: 'app-only',
      app: appPath(),
    });
    expect(s.starts).toEqual([]);
    s.configure();
    expect(await s.service().install()).toMatchObject({ action: 'installed' });
  });

  test('without an app anywhere the refusal says where one comes from', async () => {
    s.configure();
    await expect(s.service().install()).rejects.toThrow(/install\.sh.*--app/);
    expect(existsSync(s.plistPath)).toBe(false);
  });

  describe('the machine is left as it is', () => {
    const cases: {
      name: string;
      reason: ServiceObstacle['reason'];
      detail: string;
      arrange: () => Promise<void> | void;
    }[] = [
      {
        name: 'when the job runs the runtime of another installation',
        reason: 'foreign-service',
        detail: '/other/bin/stitchwire',
        arrange: async () => {
          await s.service({ source: s.released('1.0.0') }).install();
          const argv = s.job?.argv ?? [];
          await s.runs([...argv.slice(0, 2), '/other/bin/stitchwire', ...argv.slice(3)]);
        },
      },
      {
        name: 'when the job starts a program of its own',
        reason: 'foreign-service',
        detail: '/usr/local/bin/bun',
        arrange: () => s.runs(['/usr/local/bin/bun', s.runtime, 'agent']),
      },
      {
        name: 'when the Bun the job starts is not the one of its authors',
        reason: 'foreign-service',
        detail: '.bun/bin/bun',
        arrange: async () => {
          s.signing.bunTeam = 'OTHER12345';
          await bareInstallation();
        },
      },
      {
        name: 'when an agent runs without the job',
        reason: 'runs-elsewhere',
        detail: 'already runs',
        arrange: () => {
          s.answer = () => '1.0.0';
        },
      },
      {
        name: 'when Bun is not signed by its authors',
        reason: 'untrusted-bun',
        detail: 'https://bun.sh',
        arrange: () => {
          s.signing.refuse = (argv) =>
            argv.includes('-R') && argv.at(-1) === join(s.home, '.bun/bin/bun');
        },
      },
    ];
    for (const { name, reason, detail, arrange } of cases)
      test(name, async () => {
        s.configure();
        await arrange();
        const before = { starts: [...s.starts], app: existsSync(appPath()), job: s.job };
        const wanted = { reason, detail: expect.stringContaining(detail) };
        expect((await s.service().status()).obstacle).toEqual(wanted);
        expect(await s.service({ source: s.released('1.0.1') }).install()).toEqual({
          state: 'refused',
          obstacle: wanted,
        });
        expect({ starts: s.starts, app: existsSync(appPath()), job: s.job }).toEqual(
          before,
        );
      });

    test('when the running service belongs to another developer', async () => {
      s.configure();
      const program = await earlierInstallation();
      const source = s.released('1.0.0', 'OTHER12345');
      expect(await s.service({ source }).install()).toMatchObject({
        state: 'refused',
        obstacle: { reason: 'foreign-service' },
      });
      expect(s.job?.argv[0]).toBe(program);
      expect(existsSync(appPath())).toBe(false);
    });

    test('when the home directory is not the one of the account', async () => {
      s.configure();
      expect((await s.service({ adapter: undefined }).status()).obstacle).toMatchObject({
        reason: 'foreign-home',
      });
    });
  });

  test('a damaged app counts as none, so an installer replaces it', async () => {
    s.configure();
    const source = s.released('1.0.0');
    await s.service({ source }).install();
    writeFileSync(launcher(), 'damaged');
    expect((await s.service().status()).app).toMatchObject({ version: null });
    expect(await s.service({ source }).install()).toMatchObject({ action: 'updated' });
    expect((await s.service().status()).app).toMatchObject({ version: '1.0.0' });
  });

  test('uninstall removes the service and its app and keeps the configuration', async () => {
    s.configure();
    await s.service({ source: s.released('1.0.0', TEAM) }).install();
    expect(await s.service().uninstall()).toBe(true);
    expect(s.job).toBeNull();
    expect([s.plistPath, appPath(), s.config].map((path) => existsSync(path))).toEqual([
      false,
      false,
      true,
    ]);
    expect(await s.service().uninstall()).toBe(false);
  });

  test('Bun is named by the link that stays when a package manager replaces the version behind it', () => {
    const cellar = join(s.root, 'bun-1.2.3');
    const link = join(s.root, 'bun');
    writeFileSync(cellar, 'bun');
    symlinkSync(cellar, link);
    expect(stableBun(cellar, [join(s.root, 'missing'), null, link])).toBe(link);
    writeFileSync(join(s.root, 'other'), 'bun');
    expect(stableBun(cellar, [join(s.root, 'other')])).toBe(cellar);
  });
});
