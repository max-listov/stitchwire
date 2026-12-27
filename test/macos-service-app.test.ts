import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  type BuiltMacosApp,
  createDefaultMacosCommandRunner,
  macosServiceAppPath,
} from 'stitchkit/service-host/macos';
import { createTestMac } from 'stitchkit/testing/macos';
import {
  BUN_TEAM_ID,
  SERVICE_APP_NAME,
  SERVICE_PROGRAM_ID,
} from '../packages/runtime/src/macos/identity.ts';
import { buildServiceApp, MINIMUM_MACOS, packFolder } from '../scripts/release/macos.ts';

const TEAM = 'TEAM123456';

describe.if(process.platform === 'darwin')('StitchWire Service.app', () => {
  const host = createDefaultMacosCommandRunner();
  const mac = createTestMac({ team: TEAM });
  /** What draws and compiles is this machine's; what signs and asks Apple is the test's. */
  const REAL = new Set(['sips', 'iconutil', 'clang', 'lipo', 'xcrun']);
  mac.answer = (tool, args) =>
    REAL.has(tool) ? host.runCommand(`/usr/bin/${tool}`, args) : undefined;
  async function runs(executable: string, args: readonly string[]): Promise<string> {
    const { exitCode, stdout, stderr } = await host.runCommand(executable, args);
    if (exitCode !== 0) throw new Error(`${executable}: ${stderr || stdout}`);
    return stdout;
  }
  let work = '';
  let built: BuiltMacosApp;
  beforeAll(async () => {
    work = mkdtempSync(join(tmpdir(), 'stitchwire-service-app-'));
    built = await buildServiceApp(join(work, 'build.noindex'), {
      version: '1.0.0',
      release: false,
      runner: mac.runner,
    });
  });
  afterAll(() => rmSync(work, { recursive: true, force: true }));

  /** Whether the app's icon is exactly this picture of `docs/assets`, with nothing drawn over it. */
  async function shows(app: string, picture: string): Promise<boolean> {
    const scaled = join(work, `scaled-${picture}`);
    const source = join(import.meta.dir, '../docs/assets', picture);
    await runs('/usr/bin/sips', ['-z', '512', '512', source, '--out', scaled]);
    const icon = readFileSync(join(app, 'Contents/Resources/AppIcon.icns'));
    return icon.includes(readFileSync(scaled));
  }

  test('it is a background app of its own name, with the reason macOS shows for the local network', async () => {
    const value = async (key: string) =>
      (
        await runs('/usr/bin/plutil', [
          ...['-extract', key, 'raw', '-o', '-'],
          join(built.appPath, 'Contents/Info.plist'),
        ])
      ).trim();
    expect(built.signature.teamIdentifier).toBe(TEAM);
    expect(await value('CFBundleIdentifier')).toBe('com.stitchwire.app');
    expect(await value('CFBundleDisplayName')).toBe('StitchWire Service');
    expect(await value('CFBundleShortVersionString')).toBe('1.0.0');
    expect(await value('LSBackgroundOnly')).toBe('true');
    expect(await value('LSMinimumSystemVersion')).toBe(MINIMUM_MACOS);
    expect(await value('NSLocalNetworkUsageDescription')).toContain('local-network');
    expect(await shows(built.appPath, 'stitchwire-app-icon-dev.png')).toBe(true);
    expect(await shows(built.appPath, 'stitchwire-app-icon.png')).toBe(false);
  });

  test('its launcher is called stitchwire-launcher, runs on both architectures and starts nothing of the authors of Bun', async () => {
    const archs = await runs('/usr/bin/lipo', ['-archs', built.executablePath]);
    expect(archs.trim().split(' ').sort()).toEqual(['arm64', 'x86_64']);
    expect(built.executablePath.split('/').at(-1)).toBe('stitchwire-launcher');
    expect(readFileSync(built.executablePath, 'latin1')).not.toContain(BUN_TEAM_ID);
    const installed = macosServiceAppPath({
      name: SERVICE_APP_NAME,
      homeDirectory: '/h',
    });
    expect(built.appPath.split('/').at(-1)).toBe(installed.split('/').at(-1));
  });

  test('its launcher takes one program, one command and one configuration file, and names the two variables it passes on', () => {
    const text = /stitchkit-launcher-v1:([^\0]+)/.exec(
      readFileSync(built.executablePath, 'latin1'),
    )?.[1];
    expect(JSON.parse(text ?? 'null')).toEqual({
      commands: [['agent', '--config', { home: '.config/stitchwire/node.json' }]],
      programs: [SERVICE_PROGRAM_ID],
      variables: ['STITCHWIRE_BUN', 'STITCHWIRE_STATE_DIR'],
      directory: 'own',
    });
  });

  test('a release has the plain icon, and its archive no AppleDouble entries', async () => {
    const folder = join(work, 'release.noindex');
    const released = await buildServiceApp(folder, {
      ...{ version: '1.0.0', release: true, runner: mac.runner },
    });
    expect(await shows(released.appPath, 'stitchwire-app-icon.png')).toBe(true);
    expect(await shows(released.appPath, 'stitchwire-app-icon-dev.png')).toBe(false);
    // With such an attribute macOS tar adds a `._*` entry of its own.
    const picture = join(released.appPath, 'Contents/Resources/AppIcon.icns');
    await runs('/usr/bin/xattr', ['-w', 'com.example.note', 'x', picture]);
    const archive = join(work, 'out/app.tar.gz');
    await packFolder(folder, archive);
    const listed = await runs('/usr/bin/tar', ['-tzf', archive]);
    expect(listed).toContain('StitchWire Service.app/Contents/MacOS/stitchwire-launcher');
    expect(listed).not.toContain('._');
  });
});
