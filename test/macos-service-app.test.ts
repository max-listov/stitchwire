import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  type BuiltMacosApp,
  createDefaultMacosCommandRunner,
  macosServiceAppPath,
} from 'stitchkit/service-host/macos';
import { BUN_TEAM_ID, SERVICE_APP_NAME } from '../packages/runtime/src/macos/identity.ts';
import { packServiceApp } from '../scripts/macos/archive.ts';
import { runCommand } from '../scripts/macos/command.ts';
import { buildServiceApp, MINIMUM_MACOS } from '../scripts/macos/service-app.ts';
import { signingStand } from './macos-signing-stand.ts';

const TEAM = 'TEAM123456';

describe.if(process.platform === 'darwin')('StitchWire Service.app', () => {
  const host = createDefaultMacosCommandRunner();
  const stand = signingStand([TEAM]);
  let work = '';
  let built: BuiltMacosApp;
  beforeAll(async () => {
    work = mkdtempSync(join(tmpdir(), 'stitchwire-service-app-'));
    built = await buildServiceApp(
      join(work, 'build.noindex'),
      { version: '1.0.0', release: false },
      stand.runner,
    );
  });
  afterAll(() => rmSync(work, { recursive: true, force: true }));

  /** Whether the app's icon is exactly this picture of `docs/assets`, with nothing drawn over it. */
  async function shows(app: string, picture: string): Promise<boolean> {
    const scaled = join(work, `scaled-${picture}`);
    const source = join(import.meta.dir, '../docs/assets', picture);
    await runCommand(host, '/usr/bin/sips', [
      '-z',
      '512',
      '512',
      source,
      '--out',
      scaled,
    ]);
    const icon = readFileSync(join(app, 'Contents/Resources/AppIcon.icns'));
    return icon.includes(readFileSync(scaled));
  }

  test('it is a background app of its own name, with the reason macOS shows for the local network', async () => {
    const value = async (key: string) =>
      (
        await runCommand(host, '/usr/bin/plutil', [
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

  test('its launcher runs on both architectures, starts the Bun of its authors and stands where the service looks', async () => {
    const archs = await runCommand(host, '/usr/bin/lipo', [
      '-archs',
      built.executablePath,
    ]);
    expect(archs.trim().split(' ').sort()).toEqual(['arm64', 'x86_64']);
    expect(readFileSync(built.executablePath, 'latin1')).toContain(BUN_TEAM_ID);
    const installed = macosServiceAppPath({
      name: SERVICE_APP_NAME,
      homeDirectory: '/h',
    });
    expect(built.appPath.split('/').at(-1)).toBe(installed.split('/').at(-1));
  });

  test('the archive is notarized, stapled, packed without AppleDouble entries and verified as unpacked', async () => {
    const outArchive = join(work, 'out/app.tar.gz');
    const options = { outArchive, version: '1.0.0', notarizeProfile: 'test-profile' };
    // A refused ticket leaves no archive.
    stand.refuse = (argv) => argv[1] === 'stapler' && argv[2] === 'validate';
    await expect(packServiceApp(options, stand.runner)).rejects.toThrow(
      'refused by the test',
    );
    stand.refuse = () => false;
    stand.notaryStatus = 'Invalid';
    await expect(packServiceApp(options, stand.runner)).rejects.toThrow(/Apple refused/);
    expect(existsSync(outArchive)).toBe(false);

    stand.calls.length = 0;
    stand.notaryStatus = 'Accepted';
    expect(await packServiceApp(options, stand.runner)).toMatchObject({
      notarized: true,
      teamIdentifier: TEAM,
      cdHash: built.signature.cdHash,
      bytes: Bun.file(outArchive).size,
    });
    expect(stand.calls.map((argv) => argv.slice(0, 3))).toEqual([
      ['ditto', '-c', '-k'],
      ['xcrun', 'notarytool', 'submit'],
      ['xcrun', 'stapler', 'staple'],
      ['xcrun', 'stapler', 'validate'],
      ['lsregister', '-u', expect.any(String)],
      ['tar', '-czf', expect.any(String)],
      ['tar', '-xzf', expect.any(String)],
    ]);
    const unpacked = join(work, 'unpacked');
    mkdirSync(unpacked);
    await runCommand(host, '/usr/bin/tar', ['-xzf', outArchive, '-C', unpacked]);
    const released = join(unpacked, 'StitchWire Service.app');
    expect(existsSync(join(released, 'Contents/MacOS'))).toBe(true);
    expect(await shows(released, 'stitchwire-app-icon.png')).toBe(true);
    expect(await shows(released, 'stitchwire-app-icon-dev.png')).toBe(false);
    expect(await runCommand(host, '/usr/bin/tar', ['-tzf', outArchive])).not.toContain(
      '._',
    );
  }, 30_000);
});
