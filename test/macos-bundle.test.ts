import { describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import {
  createDefaultMacosCommandRunner,
  generateAppIconIcns,
} from 'stitchkit/service-host/macos';
import { packageSignedBundleArchive } from '../scripts/macos/archive.ts';
import {
  buildFingerprint,
  LAUNCHER_SOURCE,
  MINIMUM_MACOS,
  planBundle,
} from '../scripts/macos/bundle-plan.ts';
import { runCommand } from '../scripts/macos/command.ts';
import { ensureSignedBundle } from '../scripts/macos-bundle.ts';
import { signingStand } from './macos-signing-stand.ts';

const ROOT = resolve(import.meta.dir, '..');
const PLIST_PATH = join(ROOT, 'contrib/launchd/com.stitchwire.agent.plist');
const isDarwin = process.platform === 'darwin';
const TEAM = 'TEAM123456';
const OTHER_TEAM = 'OTHER12345';

/** A directory for one test, with a launcher source small enough to change and compile. */
async function withWork(run: (work: string, sourceFile: string) => Promise<void>) {
  const work = mkdtempSync(join(tmpdir(), 'stitchwire-bundle-test-'));
  try {
    const sourceFile = join(work, 'launcher.c');
    writeFileSync(sourceFile, 'int main(void) { return 0; }\n');
    await run(work, sourceFile);
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

const plistValue = (app: string, key: string) =>
  runCommand(createDefaultMacosCommandRunner(), '/usr/bin/plutil', [
    '-extract',
    key,
    'raw',
    '-o',
    '-',
    join(app, 'Contents/Info.plist'),
  ]).then((value) => value.trim());

describe('macOS bundle build inputs and fingerprint', () => {
  test('the fingerprint changes with the launcher source, version and architecture, and only with them', () =>
    withWork(async (_work, sourceFile) => {
      const base = { sourceFile, version: '1.0.0' };
      const before = planBundle(base).fingerprint;
      expect(planBundle(base).fingerprint).toBe(before);
      expect(planBundle({ ...base, version: '1.0.1' }).fingerprint).not.toBe(before);
      expect(planBundle({ ...base, arch: 'x64' }).fingerprint).not.toBe(before);
      writeFileSync(sourceFile, 'int main(void) { return 1; }\n');
      expect(planBundle(base).fingerprint).not.toBe(before);
    }));

  test('labelled, length-prefixed parts never collide when bytes move between neighbours', () => {
    expect(
      buildFingerprint([
        ['a', 'xy'],
        ['b', 'z'],
      ]),
    ).not.toBe(
      buildFingerprint([
        ['a', 'x'],
        ['b', 'yz'],
      ]),
    );
  });

  test('the default launcher source is the contrib one, compiled for the oldest macOS Bun runs on', () => {
    expect(LAUNCHER_SOURCE).toBe(join(ROOT, 'contrib/launchd/stitchwire-launcher.c'));
    const plan = planBundle({ arch: 'x64' });
    expect(plan.launcherSource).toEqual(readFileSync(LAUNCHER_SOURCE));
    expect(plan.compilerFlags).toContain(`-mmacosx-version-min=${MINIMUM_MACOS}`);
    expect(plan.compilerFlags.slice(-2)).toEqual(['-arch', 'x86_64']);
  });

  test('com.stitchwire.agent.plist template runs through StitchWire.app with Umask 63 and --config', async () => {
    const xml = readFileSync(PLIST_PATH, 'utf8');
    expect(xml).toContain('<key>AssociatedBundleIdentifiers</key>');
    expect(xml).toContain('<string>com.stitchwire.app</string>');
    expect(xml).toContain(
      '<string>/Users/USERNAME/Applications/StitchWire.app/Contents/MacOS/stitchwire-launcher</string>',
    );
    expect(xml).toContain('<string>/Users/USERNAME/.bun/bin/bun</string>');
    expect(xml).toContain('<string>/Users/USERNAME/.local/bin/stitchwire</string>');
    expect(xml).toContain('<string>--config</string>');
    expect(xml).toContain('<key>Umask</key>');
    expect(xml).toContain('<integer>63</integer>');
    // A machine without a Developer ID is told how to run without the launcher.
    expect(xml.replace(/\s+/g, ' ')).toContain(
      'delete the stitchwire-launcher line from ProgramArguments',
    );
    if (isDarwin)
      await runCommand(createDefaultMacosCommandRunner(), '/usr/bin/plutil', [
        '-lint',
        PLIST_PATH,
      ]);
  });
});

describe.if(isDarwin)('StitchWire.app is built, kept and replaced (macOS)', () => {
  test('the brand mark draws into a tile with transparent corners', () =>
    withWork(async (work) => {
      const outputPath = join(work, 'AppIcon.icns');
      const { byteLength } = await generateAppIconIcns({
        source: planBundle().icon,
        outputPath,
      });
      expect(readFileSync(outputPath).subarray(0, 4).toString('ascii')).toBe('icns');
      expect(byteLength).toBeGreaterThan(10_000);
    }));

  test('a missing bundle is installed, a current one is left alone, and changed inputs or --force replace it', () =>
    withWork(async (work, sourceFile) => {
      const stand = signingStand([TEAM]);
      const options = { installDir: work, sourceFile, version: '1.0.0' };
      const app = join(work, 'StitchWire.app');

      const first = await ensureSignedBundle(options, stand);
      expect(first).toMatchObject({
        state: 'installed',
        reason: `${app} does not exist`,
        teamIdentifier: TEAM,
        fingerprint: planBundle(options).fingerprint,
        executablePath: join(app, 'Contents/MacOS/stitchwire-launcher'),
      });
      expect(await plistValue(app, 'CFBundleIdentifier')).toBe('com.stitchwire.app');
      expect(await plistValue(app, 'CFBundleExecutable')).toBe('stitchwire-launcher');
      expect(await plistValue(app, 'CFBundleShortVersionString')).toBe('1.0.0');
      expect(await plistValue(app, 'LSBackgroundOnly')).toBe('true');
      expect(await plistValue(app, 'LSMinimumSystemVersion')).toBe(MINIMUM_MACOS);
      expect(await plistValue(app, 'NSLocalNetworkUsageDescription')).toContain(
        'local-network',
      );
      // The installer reads this key of the same bundle to tell one build from another.
      expect(await plistValue(app, 'StitchWireBuildFingerprint')).toBe(first.fingerprint);

      const registrations = stand.calls.length;
      expect(await ensureSignedBundle(options, stand)).toEqual({
        ...first,
        state: 'current',
        reason: undefined,
      });
      expect(stand.calls).toHaveLength(registrations);

      expect(await ensureSignedBundle({ ...options, force: true }, stand)).toMatchObject({
        state: 'installed',
        reason: 'forced',
        cdHash: first.cdHash,
      });

      writeFileSync(sourceFile, 'int main(void) { return 3; }\n');
      const changed = await ensureSignedBundle(options, stand);
      expect(changed.reason).toContain(`installed fingerprint ${first.fingerprint}`);
      expect(changed.cdHash).not.toBe(first.cdHash);
      expect(readdirSync(work).sort()).toEqual(['StitchWire.app', 'launcher.c']);
      expect(stand.calls.filter(([tool]) => tool === 'xcrun')).toEqual([]);
    }));

  test(
    'a damaged bundle is replaced; one of another team is refused before anything changes',
    () =>
      withWork(async (work, sourceFile) => {
        const stand = signingStand([TEAM]);
        const options = { installDir: work, sourceFile, version: '1.0.0' };
        const launcher = join(work, 'StitchWire.app/Contents/MacOS/stitchwire-launcher');
        const first = await ensureSignedBundle(options, stand);

        writeFileSync(launcher, 'damaged');
        const repaired = await ensureSignedBundle(options, stand);
        expect(repaired.reason).toContain('installed bundle failed verification');
        expect(repaired.cdHash).toBe(first.cdHash);

        // The keychain holds two teams: the installed bundle says which one signs.
        stand.teams = [OTHER_TEAM, TEAM];
        const kept = await ensureSignedBundle({ ...options, version: '1.0.1' }, stand);
        expect(kept.teamIdentifier).toBe(TEAM);

        stand.teams = [OTHER_TEAM];
        const next = { ...options, version: '1.0.2' };
        await expect(ensureSignedBundle(next, stand)).rejects.toThrow(
          `No valid Developer ID Application certificate found for team ${TEAM}`,
        );
        await expect(
          ensureSignedBundle(
            { ...next, identity: `Developer ID Application: Example (${OTHER_TEAM})` },
            stand,
          ),
        ).rejects.toThrow(`belongs to team ${OTHER_TEAM}, expected ${TEAM}`);
        await expect(
          ensureSignedBundle({ ...next, identity: '-' }, stand),
        ).rejects.toThrow(/ad-hoc/);
        expect(await plistValue(join(work, 'StitchWire.app'), 'CFBundleVersion')).toBe(
          '1.0.1',
        );
      }),
    30_000,
  );

  test('a bundle that fails verification in place gives way to the previous one', () =>
    withWork(async (work, sourceFile) => {
      const stand = signingStand([TEAM]);
      const options = { installDir: work, sourceFile, version: '1.0.0' };
      const app = join(work, 'StitchWire.app');
      const first = await ensureSignedBundle(options, stand);
      let checksInPlace = 0;
      // The first check in place reads the installed bundle, the second one is after the swap.
      stand.refuse = (argv) =>
        argv.includes('--verify') && argv.at(-1) === app && ++checksInPlace === 2;
      await expect(
        ensureSignedBundle({ ...options, version: '1.0.1' }, stand),
      ).rejects.toThrow('refused by the test');
      expect(checksInPlace).toBe(2);
      expect(await ensureSignedBundle(options, stand)).toMatchObject({
        state: 'current',
        cdHash: first.cdHash,
      });
      expect(readdirSync(work).sort()).toEqual(['StitchWire.app', 'launcher.c']);
    }));

  test('a bundle under a name of another case is current by content and still gets its own name', () =>
    withWork(async (work, sourceFile) => {
      const stand = signingStand([TEAM]);
      const options = { installDir: work, sourceFile, version: '1.0.0' };
      const first = await ensureSignedBundle(options, stand);
      renameSync(join(work, 'StitchWire.app'), join(work, 'stitchwire.app'));
      const renamed = await ensureSignedBundle(options, stand);
      expect(renamed.reason).toBe(
        'bundle directory name is stitchwire.app, expected StitchWire.app',
      );
      expect(renamed.cdHash).toBe(first.cdHash);
      expect(readdirSync(work).sort()).toEqual(['StitchWire.app', 'launcher.c']);
    }));

  test(
    'an archive is notarized, stapled, packed without AppleDouble entries and verified as unpacked',
    () =>
      withWork(async (work, sourceFile) => {
        const stand = signingStand([TEAM]);
        const outArchive = join(work, 'out/stitchwire-app-1.0.0.darwin-x64.tar.gz');
        const options = {
          arch: 'x64',
          outArchive,
          sourceFile,
          version: '1.0.0',
          notarizeProfile: 'test-profile',
        } as const;
        // A refused ticket leaves no archive, and the record `stapler` may have made is dropped.
        stand.refuse = (argv) => argv[1] === 'stapler' && argv[2] === 'validate';
        await expect(packageSignedBundleArchive(options, stand.runner)).rejects.toThrow(
          'refused by the test',
        );
        expect(existsSync(outArchive)).toBe(false);
        expect(stand.calls.at(-1)?.slice(0, 2)).toEqual(['lsregister', '-u']);

        stand.calls.length = 0;
        stand.refuse = () => false;
        stand.notaryStatus = 'Invalid';
        await expect(packageSignedBundleArchive(options, stand.runner)).rejects.toThrow(
          /Apple refused StitchWire\.app: Invalid\. .*notarytool log submission/,
        );
        expect(existsSync(outArchive)).toBe(false);
        expect(stand.calls.some((argv) => argv[1] === 'stapler')).toBe(false);

        stand.calls.length = 0;
        stand.notaryStatus = 'Accepted';
        const packed = await packageSignedBundleArchive(options, stand.runner);
        expect(packed).toMatchObject({
          arch: 'x64',
          notarized: true,
          teamIdentifier: TEAM,
          fingerprint: planBundle(options).fingerprint,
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
        expect(stand.calls[1]).toContain('test-profile');

        const unpacked = join(work, 'unpacked');
        mkdirSync(unpacked);
        const host = createDefaultMacosCommandRunner();
        await runCommand(host, '/usr/bin/tar', ['-xzf', outArchive, '-C', unpacked]);
        const launcher = join(
          unpacked,
          'StitchWire.app/Contents/MacOS/stitchwire-launcher',
        );
        expect(await runCommand(host, '/usr/bin/lipo', ['-archs', launcher])).toContain(
          'x86_64',
        );
        const names = await runCommand(host, '/usr/bin/tar', ['-tzf', outArchive]);
        expect(names).not.toContain('._');

        await expect(
          packageSignedBundleArchive({ ...options, notarizeProfile: '  ' }, stand.runner),
        ).rejects.toThrow('credentials.keychainProfile is empty');
      }),
    30_000,
  );
});
