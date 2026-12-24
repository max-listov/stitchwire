import { afterAll, beforeEach, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { type ProcessRunner, runProcess } from '../scripts/installer/process.ts';
import { macosAppArchive } from '../scripts/runtime-assets.ts';
import {
  appArchive,
  type InstallStand,
  installStand,
  invokeInstallerDirect,
  isDarwin,
  leftovers,
  type Release,
  release,
  resealed,
} from './install-stand.ts';

const LABEL = 'com.stitchwire.agent';
const DOMAIN = process.getuid?.() === 0 ? 'system' : `gui/${process.getuid?.()}`;

/** What the installer does about the macOS service; the service itself is `stitchwire service`. */
describe('the installer and the macOS service', () => {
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

  const withApp = (version: string, archive = appArchive(s.work, version)): Release =>
    resealed(release(version), (manifest) => manifest, archive);
  /** What `stitchwire service` answers on this machine; a verb left out succeeds. */
  const machine = (answers: object) =>
    writeFileSync(join(configDir, 'service.json'), JSON.stringify(answers));
  const status = (change: object = {}) => ({
    app: { version: null, registered: false },
    service: { installed: false, movePending: false },
    configured: true,
    obstacle: null,
    ...change,
  });
  const calls = (): object[] => {
    const file = join(configDir, 'service-calls');
    if (!existsSync(file)) return [];
    const lines = readFileSync(file, 'utf8').split('\n').filter(Boolean);
    return lines.map((line) => JSON.parse(line));
  };
  const asked = (by: string) => ({
    ...{ by, verb: 'status', app: false },
    rest: ['--runtime', join(prefix, 'bin/stitchwire'), '--json'],
  });
  const installed = (by: string, app: boolean) => ({
    ...{ by, verb: 'install', app },
    rest: app ? ['--json', '--app'] : ['--json'],
  });

  /** launchd with the agent's job running the installed file, or with no job at all. */
  function launchd(job: boolean) {
    const restarts: string[] = [];
    const answers = (stdout: string) => ({
      ...{ exitCode: 0, signalCode: null, stdout, stderr: '' },
      ...{ timedOut: false, aborted: false },
    });
    const runner: ProcessRunner = async (argv, options) => {
      const line = `/app/launcher /bun ${join(prefix, 'bin/stitchwire')} agent`;
      if (argv[0] === 'ps') return answers(job ? `4242 1 ${line}\n` : '');
      if (argv[0] === 'launchctl' && argv[1] === 'list')
        return answers(job ? `4242\t0\t${LABEL}\n` : '');
      if (argv[0] === 'launchctl') {
        restarts.push(argv.slice(1).join(' '));
        return answers('');
      }
      return runProcess(argv, options);
    };
    return { runner, restarts };
  }
  const restart = `kickstart -k ${DOMAIN}/${LABEL}`;
  const run = (runner: ProcessRunner, platform = 'darwin') =>
    invokeInstallerDirect(s, {
      prefix,
      platform,
      args: ['--json'],
      env: { STITCHWIRE_CONFIG_DIR: configDir },
      deps: { runner, confirmDeadlineMs: 0 },
    });
  /** The release that stands on the machine before the one under test. */
  async function standing(version: string): Promise<void> {
    s.published = release(version);
    expect((await run(launchd(false).runner)).exitCode).toBe(0);
    writeFileSync(join(configDir, 'service-calls'), '');
  }
  const asksArchive = () =>
    s.requests.filter((path) => path === `/${macosAppArchive('0.99.2')}`).length;

  test('a new machine gets the app of the release and the service, and a repeat asks for neither', async () => {
    s.published = withApp('0.99.2');
    machine({ status: status() });
    const first = await run(launchd(false).runner);
    expect({ code: first.exitCode, stderr: first.stderr }).toMatchObject({ code: 0 });
    expect(calls()).toEqual([asked('0.99.2'), installed('0.99.2', true)]);
    expect(asksArchive()).toBe(1);

    machine({
      status: status({
        app: { version: '0.99.2', registered: true },
        service: { installed: true, movePending: false },
      }),
    });
    const repeat = await run(launchd(true).runner);
    expect(JSON.parse(repeat.stdout)).toMatchObject({ action: 'noop', changed: false });
    expect(calls().slice(2)).toEqual([asked('0.99.2')]);
    expect(asksArchive()).toBe(0);
  });

  test('a service that waits to be moved, or an app macOS does not know, is repaired without a download', async () => {
    await standing('0.99.2');
    const app = { version: '0.99.2', registered: true };
    const service = { installed: true, movePending: false };
    for (const state of [
      { app, service: { ...service, movePending: true } },
      { app: { ...app, registered: false }, service },
      { app, service: { ...service, installed: false } },
    ]) {
      writeFileSync(join(configDir, 'service-calls'), '');
      machine({ status: status(state) });
      const { runner, restarts } = launchd(true);
      const repaired = await run(runner);
      expect(repaired.exitCode).toBe(0);
      // The runtime waited for its own service, so nothing about it is left unconfirmed.
      expect(repaired.stdout).not.toContain('version not confirmed');
      expect(calls()).toEqual([asked('0.99.2'), installed('0.99.2', false)]);
      expect(asksArchive()).toBe(0);
      expect(restarts).toEqual([]);
    }
  });

  test('an upgrade lets the runtime restart its own service, once', async () => {
    await standing('0.99.1');
    s.published = withApp('0.99.2');
    machine({ status: status({ service: { installed: true, movePending: true } }) });
    const { runner, restarts } = launchd(true);
    const upgraded = await run(runner);
    expect(JSON.parse(upgraded.stdout)).toMatchObject({
      action: 'updated',
      restarted: [LABEL],
    });
    expect(calls()).toEqual([asked('0.99.2'), installed('0.99.2', true)]);
    expect(restarts).toEqual([]);
  });

  test('a service left alone is named in the warnings and restarted as it is', async () => {
    await standing('0.99.1');
    // Seen before the files are replaced, or only when the app that is installed says whose it is.
    for (const [answers, downloads] of [
      [{ status: status({ obstacle: { reason: 'any', detail: 'somebody else' } }) }, 0],
      [
        {
          status: status(),
          install: { state: 'refused', obstacle: { detail: 'somebody else' } },
        },
        1,
      ],
    ] as const) {
      prefix = join(s.work, `left-alone-${downloads}`);
      await standing('0.99.1');
      s.published = withApp('0.99.2');
      machine(answers);
      const { runner, restarts } = launchd(true);
      const upgraded = await run(runner);
      expect(upgraded.exitCode).toBe(0);
      expect(JSON.parse(upgraded.stdout).warnings).toContain('somebody else');
      expect(restarts).toEqual([restart]);
      expect(asksArchive()).toBe(downloads);
      machine({});
    }
  });

  test('a service that does not start puts the previous files back, and the reason is the last line', async () => {
    for (const existed of [true, false]) {
      machine({});
      prefix = join(s.work, `failed-${existed}`);
      await standing('0.99.1');
      s.published = withApp('0.99.2');
      machine({
        status: status({ service: { installed: existed, movePending: existed } }),
        install: { fails: 'it did not answer' },
      });
      const { runner, restarts } = launchd(existed);
      const failed = await run(runner);
      expect({ code: failed.exitCode, stdout: failed.stdout }).toEqual({
        code: 1,
        stdout: '',
      });
      expect(failed.stderr.trim().split('\n').at(-1)).toBe(
        'the macOS service was not installed: it did not answer',
      );
      expect(s.installed(prefix).binary).toBe(release('0.99.1').binary);
      expect(leftovers(prefix)).toEqual([]);
      // One that was here runs the previous files again; one this run added is taken away.
      expect(restarts).toEqual(existed ? [restart] : []);
      expect(calls().slice(2)).toEqual(
        existed
          ? []
          : [{ by: '0.99.2', verb: 'uninstall', rest: ['--json'], app: false }],
      );
    }
  });

  test('a release without the archive, with another one or with something else in it changes nothing', async () => {
    await standing('0.99.1');
    machine({ status: status() });
    const damaged = withApp('0.99.2');
    damaged.files[`/${macosAppArchive('0.99.2')}`] = Buffer.from('damaged');
    for (const [published, code, reason] of [
      [release('0.99.2'), 3, 'SHA256SUMS does not list'],
      [damaged, 3, 'checksum mismatch'],
      [
        withApp('0.99.2', appArchive(s.work, '0.99.2', 'Another.app')),
        1,
        'does not contain StitchWire Service.app',
      ],
    ] as const) {
      s.published = published;
      const refused = await run(launchd(false).runner);
      expect({ reason, code: refused.exitCode }).toEqual({ reason, code });
      expect(refused.stderr).toContain(reason);
      expect(s.installed(prefix).binary).toBe(release('0.99.1').binary);
    }
    expect(calls().every((call) => 'verb' in call && call.verb === 'status')).toBe(true);
  });

  test('a release that knows no service leaves it alone and says so; Linux is not asked', async () => {
    s.published = release('0.99.2');
    machine({ status: { fails: "unknown command 'service'" } });
    const old = await run(launchd(false).runner);
    expect(old.exitCode).toBe(0);
    expect(JSON.parse(old.stdout).warnings).toContain(
      "stitchwire 0.99.2 did not say how its macOS service stands: unknown command 'service'",
    );
    writeFileSync(join(configDir, 'service-calls'), '');
    prefix = join(s.work, 'linux');
    expect((await run(launchd(false).runner, 'linux')).exitCode).toBe(0);
    expect(calls()).toEqual([]);
  });

  test('without a node configuration the installer says how the service starts later', async () => {
    s.published = withApp('0.99.2');
    machine({ status: status({ configured: false }), install: { state: 'app-only' } });
    const ready = await run(launchd(false).runner);
    expect(ready.exitCode).toBe(0);
    expect(ready.stderr).toContain('`stitchwire service install`');
  });

  test.if(isDarwin)(
    'interrupted during the change of the service, it waits for that, rolls back and exits 143',
    async () => {
      await standing('0.99.1');
      s.published = withApp('0.99.2');
      machine({ status: status(), signalParent: true });
      const scratch = join(s.work, 'interrupted-tmp');
      mkdirSync(scratch);
      const stopped = await s.run(prefix, {
        STITCHWIRE_CONFIG_DIR: configDir,
        TMPDIR: scratch,
      });
      expect(stopped.exitCode).toBe(143);
      expect(stopped.stderr).toContain('the previous installation was put back');
      expect(stopped.stdout).not.toContain('ready:');
      expect(calls()).toEqual([
        asked('0.99.2'),
        installed('0.99.2', true),
        { finished: true },
        { by: '0.99.2', verb: 'uninstall', rest: ['--json'], app: false },
      ]);
      expect(s.installed(prefix).binary).toBe(release('0.99.1').binary);
      expect(leftovers(prefix)).toEqual([]);
      expect(readdirSync(scratch)).toEqual([]);
    },
  );
});
