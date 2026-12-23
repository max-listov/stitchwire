import { afterAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, join } from 'node:path';
import { LSREGISTER_PATH } from 'stitchkit/service-host/macos';
import { macosAppArchive } from '../scripts/runtime-assets.ts';
import {
  appLeftovers,
  buildSignedAppArchive,
  type InstallStand,
  installStand,
  isDarwin,
  leftovers,
  release,
  resealed,
  signerPublicKeyPem,
} from './install-stand.ts';

/** Extracts `path:` lines from `lsregister -dump Bundle` matching any of `needles`. */
function findLaunchServicesBundleMatches(
  dumpText: string,
  needles: readonly string[],
): string[] {
  const matches: string[] = [];
  for (const line of dumpText.split('\n')) {
    const trimmed = line.trimStart();
    if (!trimmed.startsWith('path:')) continue;
    const value = trimmed.slice('path:'.length).trim();
    if (needles.some((needle) => needle.length > 0 && value.includes(needle))) {
      matches.push(value);
    }
  }
  return matches;
}

describe('contrib/install.sh --with-macos-app E2E', () => {
  const s: InstallStand = installStand();
  afterAll(() => s.close());

  test.if(isDarwin)(
    '--with-macos-app refuses before any download when tar, codesign, plutil, or ditto is missing on PATH',
    async () => {
      s.published = release('0.99.1');
      const allTools = ['tar', 'codesign', 'plutil', 'ditto'] as const;
      for (const missing of allTools) {
        const subset = allTools.filter((tool) => tool !== missing);
        const toolPath = s.toolsOnly(`macos-missing-${missing}`, [...subset]);
        const prefix = join(s.work, `macos-missing-${missing}-prefix`);
        const failed = await s.run(prefix, { PATH: toolPath }, ['--with-macos-app']);
        expect({ missing, exitCode: failed.exitCode }).toEqual({ missing, exitCode: 1 });
        expect(failed.stderr).toContain(`${missing} is required for --with-macos-app`);
        expect(s.requests).toEqual([]);
        expect(existsSync(prefix)).toBe(false);
      }
    },
  );

  test.if(isDarwin)(
    '--with-macos-app verifies checksum and codesign, installs StitchWire.app idempotently, normalizes APFS casing and refuses missing archive',
    async () => {
      const prefix = join(s.work, 'macos-app-prefix');
      const appDir = join(s.work, 'Applications');
      const arch = process.arch === 'arm64' ? 'arm64' : 'x64';
      const archiveName = macosAppArchive('0.99.9', arch);

      // Missing archive from SHA256SUMS refuses before touching installed files.
      s.published = release('0.99.9');
      const missingArchive = await s.run(prefix, { STITCHWIRE_APP_DIR: appDir }, [
        '--with-macos-app',
      ]);
      expect(missingArchive.exitCode).toBe(3);
      expect(missingArchive.stderr).toContain(`SHA256SUMS does not list ${archiveName}`);
      expect(existsSync(join(appDir, 'StitchWire.app'))).toBe(false);

      // Build a minimal signed StitchWire.app bundle (ad-hoc for CI without Developer ID) and pack it.
      const { fakeApp, archiveBytes } = buildSignedAppArchive(
        s.work,
        'fake-app',
        '0.99.9',
        'test-fp-0999',
      );

      // Seed a mismatched-case pre-existing bundle (`stitchwire.app`) with the same fingerprint so
      // the installer must still replace it and produce exact on-disk casing `StitchWire.app`.
      mkdirSync(appDir, { recursive: true });
      const wrongCaseApp = join(appDir, 'stitchwire.app');
      const seeded = Bun.spawnSync(['ditto', fakeApp, wrongCaseApp], {
        stdout: 'pipe',
        stderr: 'pipe',
      });
      expect(seeded.exitCode).toBe(0);

      const goodPem = join(s.work, 'macos-app.pub.pem');
      writeFileSync(goodPem, signerPublicKeyPem);
      s.published = resealed(release('0.99.9'), (text) => text, {
        [archiveName]: archiveBytes,
      });

      const installed = await s.run(prefix, { STITCHWIRE_APP_DIR: appDir }, [
        '--with-macos-app',
        '--pubkey',
        goodPem,
        '--json',
      ]);
      expect({ exitCode: installed.exitCode, stderr: installed.stderr }).toMatchObject({
        exitCode: 0,
      });
      expect(JSON.parse(installed.stdout.trim())).toMatchObject({
        tool: 'stitchwire',
        action: 'installed',
        toVersion: '0.99.9',
      });
      expect(readdirSync(appDir)).toContain('StitchWire.app');
      expect(readdirSync(appDir)).not.toContain('stitchwire.app');
      expect(
        existsSync(join(appDir, 'StitchWire.app/Contents/MacOS/stitchwire-launcher')),
      ).toBe(true);
      const verified = Bun.spawnSync(
        ['codesign', '--verify', '--deep', '--strict', join(appDir, 'StitchWire.app')],
        { stdout: 'pipe', stderr: 'pipe' },
      );
      expect(verified.exitCode).toBe(0);

      // Idempotent repeat: exact casing, fingerprint and signature match, so changed=false.
      const repeat = await s.run(prefix, { STITCHWIRE_APP_DIR: appDir }, [
        '--with-macos-app',
        '--pubkey',
        goodPem,
        '--json',
      ]);
      expect(repeat.exitCode).toBe(0);
      expect(JSON.parse(repeat.stdout.trim())).toMatchObject({
        action: 'noop',
        toVersion: '0.99.9',
      });
    },
  );

  test.if(isDarwin)(
    'successful post-swap .app rollback restores previous CLI version, sidecar, and verified signed bundle with zero leftovers',
    async () => {
      const realCodesign = Bun.which('codesign');
      if (realCodesign === null) throw new Error('test needs codesign on PATH');

      const prefix = join(s.work, 'app-postswap-ok-prefix');
      const appDir = join(s.work, 'app-postswap-ok-apps');
      const scratch = join(s.work, 'app-postswap-ok-tmp');
      mkdirSync(scratch, { recursive: true });

      const v1 = buildSignedAppArchive(
        s.work,
        'app-postswap-ok-v1',
        '0.99.1',
        'test-fp-old-postswap',
      );
      s.published = resealed(release('0.99.1'), (text) => text, {
        [v1.archiveName]: v1.archiveBytes,
      });
      expect(
        (await s.run(prefix, { STITCHWIRE_APP_DIR: appDir }, ['--with-macos-app']))
          .exitCode,
      ).toBe(0);
      const before = s.installed(prefix);

      const v2 = buildSignedAppArchive(
        s.work,
        'app-postswap-ok-v2',
        '0.99.2',
        'test-fp-new-postswap',
      );
      s.published = resealed(release('0.99.2'), (text) => text, {
        [v2.archiveName]: v2.archiveBytes,
      });

      const shim = s.shim(
        'app-postswap-ok-codesign',
        'codesign',
        `#!/bin/sh
for last in "$@"; do :; done
if [ -n "\${FAIL_CODESIGN_PATH:-}" ] && [ "$last" = "$FAIL_CODESIGN_PATH" ]; then exit 1; fi
exec "${realCodesign}" "$@"
`,
      );
      const appDest = join(appDir, 'StitchWire.app');
      const rolledBack = await s.run(
        prefix,
        {
          PATH: `${shim}:${process.env.PATH ?? '/usr/bin:/bin'}`,
          STITCHWIRE_APP_DIR: appDir,
          TMPDIR: scratch,
          FAIL_CODESIGN_PATH: appDest,
        },
        ['--with-macos-app'],
      );
      expect(rolledBack.exitCode).toBe(1);
      expect(rolledBack.stderr).toContain('the previous installation was put back');
      expect(s.installed(prefix)).toEqual(before);

      const versionProbe = Bun.spawnSync({
        cmd: [process.execPath, join(prefix, 'bin/stitchwire'), '--version'],
        stdout: 'pipe',
        stderr: 'pipe',
      });
      expect(versionProbe.exitCode).toBe(0);
      expect(versionProbe.stdout.toString().trim()).toBe('0.99.1');

      const verifyApp = Bun.spawnSync({
        cmd: [realCodesign, '--verify', '--deep', '--strict', appDest],
        stdout: 'pipe',
        stderr: 'pipe',
      });
      expect(verifyApp.exitCode).toBe(0);
      expect(readFileSync(join(appDest, 'Contents/Info.plist'), 'utf8')).toContain(
        'test-fp-old-postswap',
      );
      expect(leftovers(prefix)).toEqual([]);
      expect(appLeftovers(appDir)).toEqual([]);
      expect(readdirSync(scratch)).toEqual([]);
    },
  );

  test.if(isDarwin)(
    'real E2E SIGTERM delivered during post-swap codesign terminates the child, rolls back everything and exits 143',
    async () => {
      const realCodesign = Bun.which('codesign');
      if (realCodesign === null) throw new Error('test needs codesign on PATH');

      const prefix = join(s.work, 'e2e-sigterm-prefix');
      const appDir = join(s.work, 'e2e-sigterm-apps');
      const scratch = join(s.work, 'e2e-sigterm-tmp');
      mkdirSync(scratch, { recursive: true });

      const v1 = buildSignedAppArchive(
        s.work,
        'e2e-sigterm-v1',
        '0.99.1',
        'test-fp-sigterm-old',
      );
      s.published = resealed(release('0.99.1'), (text) => text, {
        [v1.archiveName]: v1.archiveBytes,
      });
      expect(
        (await s.run(prefix, { STITCHWIRE_APP_DIR: appDir }, ['--with-macos-app']))
          .exitCode,
      ).toBe(0);
      const before = s.installed(prefix);

      const v2 = buildSignedAppArchive(
        s.work,
        'e2e-sigterm-v2',
        '0.99.2',
        'test-fp-sigterm-new',
      );
      s.published = resealed(release('0.99.2'), (text) => text, {
        [v2.archiveName]: v2.archiveBytes,
      });

      const appDest = join(appDir, 'StitchWire.app');
      // Because the Bash shim uses `exec "$bun"`, $PPID of codesign is the Bun installer process.
      // After sending SIGTERM, `exec sleep 30` proves async Bun.spawn tears the child down immediately.
      const shim = s.shim(
        'e2e-sigterm-codesign',
        'codesign',
        `#!/bin/sh
for last in "$@"; do :; done
if [ "$last" = "${appDest}" ]; then
  kill -TERM "$PPID"
  exec sleep 30
fi
exec "${realCodesign}" "$@"
`,
      );

      const interrupted = await s.run(
        prefix,
        {
          PATH: `${shim}:${process.env.PATH ?? '/usr/bin:/bin'}`,
          STITCHWIRE_APP_DIR: appDir,
          TMPDIR: scratch,
        },
        ['--with-macos-app'],
      );
      expect(interrupted.exitCode).toBe(143);
      expect(interrupted.stderr).toContain('the previous installation was put back');
      expect(interrupted.stdout).not.toContain('ready:');
      expect(interrupted.stderr).not.toContain('ready:');
      expect(s.installed(prefix)).toEqual(before);
      expect(readFileSync(join(appDest, 'Contents/Info.plist'), 'utf8')).toContain(
        'test-fp-sigterm-old',
      );
      expect(
        Bun.spawnSync([realCodesign, '--verify', '--deep', '--strict', appDest], {
          stdout: 'pipe',
          stderr: 'pipe',
        }).exitCode,
      ).toBe(0);
      expect(leftovers(prefix)).toEqual([]);
      expect(appLeftovers(appDir)).toEqual([]);
      expect(readdirSync(scratch)).toEqual([]);
    },
  );

  test('LaunchServices dump matcher catches synthetic stitchwire-install-sh entries and E2E rejects invalid STITCHWIRE_SKIP_LAUNCHSERVICES fail-closed', async () => {
    const syntheticDump = [
      '--------------------------------------------------------------------------------',
      'bundle id:                  StitchWire (0x1234)',
      'path:                       /private/var/folders/xx/T/stitchwire-install-sh-abc123/work.noindex/Applications/StitchWire.app (0x5678)',
      'identifier:                 com.stitchwire.app',
      '--------------------------------------------------------------------------------',
      'bundle id:                  Finder (0x0001)',
      'path:                       /System/Library/CoreServices/Finder.app (0x0002)',
      'identifier:                 com.apple.finder',
    ].join('\n');
    expect(
      findLaunchServicesBundleMatches(syntheticDump, ['stitchwire-install-sh-abc123']),
    ).toEqual([
      '/private/var/folders/xx/T/stitchwire-install-sh-abc123/work.noindex/Applications/StitchWire.app (0x5678)',
    ]);
    expect(
      findLaunchServicesBundleMatches(syntheticDump, ['stitchwire-install-sh-other']),
    ).toEqual([]);
    expect(
      findLaunchServicesBundleMatches(syntheticDump, [
        '/System/Library/CoreServices/Finder.app',
      ]),
    ).toHaveLength(1);

    const badSkip = await s.run(join(s.work, 'bad-skip-prefix'), {
      STITCHWIRE_SKIP_LAUNCHSERVICES: 'yes',
    });
    expect(badSkip.exitCode).toBe(1);
    expect(badSkip.stderr).toContain(
      "STITCHWIRE_SKIP_LAUNCHSERVICES must be '0' or '1' (got 'yes')",
    );
    expect(s.requests).toEqual([]);
  });

  test.if(isDarwin)(
    'macOS E2E --with-macos-app runs keep temporary bundles inside *.noindex and register zero entries in system LaunchServices',
    async () => {
      const standTag = basename(s.root);
      expect(standTag.startsWith('stitchwire-install-sh-')).toBe(true);
      expect(s.work.endsWith('.noindex')).toBe(true);

      // Run a self-contained `--with-macos-app` install inside this test so filtering (`-t`) or
      // randomized test ordering still exercises the real installer path before inspecting LaunchServices.
      const prefix = join(s.work, 'ls-clean-prefix');
      const appDir = join(s.work, 'ls-clean-apps');
      const bundle = buildSignedAppArchive(
        s.work,
        'ls-clean-v1',
        '0.99.8',
        'test-fp-ls-clean',
      );
      s.published = resealed(release('0.99.8'), (text) => text, {
        [bundle.archiveName]: bundle.archiveBytes,
      });
      const installed = await s.run(prefix, { STITCHWIRE_APP_DIR: appDir }, [
        '--with-macos-app',
      ]);
      expect({ exitCode: installed.exitCode, stderr: installed.stderr }).toMatchObject({
        exitCode: 0,
      });
      expect(
        existsSync(join(appDir, 'StitchWire.app/Contents/MacOS/stitchwire-launcher')),
      ).toBe(true);

      const child = Bun.spawn([LSREGISTER_PATH, '-dump', 'Bundle'], {
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const [exitCode, dumpText, stderr] = await Promise.all([
        child.exited,
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
      ]);
      expect({ exitCode, stderr }).toEqual({ exitCode: 0, stderr: '' });
      // Positive control: prove the full Bundle table was read and contains a real macOS system bundle.
      expect(
        findLaunchServicesBundleMatches(dumpText, [
          '/System/Library/CoreServices/Finder.app',
        ]).length,
      ).toBeGreaterThan(0);
      // Cleanliness assertion: zero LaunchServices records registered for this stand's stitchwire-install-sh-* tree.
      expect(findLaunchServicesBundleMatches(dumpText, [standTag, s.work])).toEqual([]);
    },
    // `lsregister -dump Bundle` serializes the full host LaunchServices table (~15–35 MB) and can exceed Bun's 5 s default under load.
    20_000,
  );
});
