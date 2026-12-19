import { describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { archCFlags, notarizeAndStapleBundle, packageSignedBundleArchive } from '../scripts/macos/archive.ts';
import {
  buildInfoPlist,
  buildFingerprint,
  DEFAULT_BUNDLE_ID,
  DEFAULT_EXECUTABLE,
  DEFAULT_LAUNCHER_SOURCE,
  planBundle,
  readBundleFingerprint,
} from '../scripts/macos/bundle-plan.ts';
import { runStrict } from '../scripts/macos/codesign.ts';
import {
  buildIcns,
  DEFAULT_BRAND_ICON,
  framedBrandIconSvg,
  resolveIconSource,
} from '../scripts/macos/icon.ts';
import {
  checkBuiltBundle,
  ensureSignedBundle,
  type InstalledBundle,
  installSignedBundle,
  writeInfoPlist,
} from '../scripts/macos-bundle.ts';
import {
  BundleRollbackFailed,
  exchangeBundles,
  findInstalledEntryName,
  installVerifiedBundle,
  RECOVERY_MARKER,
  replaceThroughStaging,
  resolveStagingRoot,
} from '../scripts/macos/bundle-swap.ts';

const noopLs = { register: () => {}, unregister: () => {} };

const ROOT = resolve(import.meta.dir, '..');
const PLIST_PATH = join(ROOT, 'contrib/launchd/com.stitchwire.agent.plist');
const isDarwin = process.platform === 'darwin';

const validDetails = {
  identifier: DEFAULT_BUNDLE_ID,
  authorities: ['Developer ID Application: Example (TEAM123456)'],
  teamIdentifier: 'TEAM123456',
  cdHash: '1111222233334444',
};

/** A launcher source and an installed bundle stub in a fresh `.noindex` directory; the bundle's signature is whatever `verify` says. */
function bundleStand() {
  const root = mkdtempSync(join(tmpdir(), 'stitchwire-ensure-'));
  const work = join(root, 'work.noindex');
  mkdirSync(work);
  const sourceFile = join(work, 'launcher.c');
  writeFileSync(sourceFile, 'int main(void) { return 0; }\n');
  const app = join(work, 'StitchWire.app');
  mkdirSync(join(app, 'Contents/MacOS'), { recursive: true });
  writeFileSync(join(app, 'Contents/MacOS', DEFAULT_EXECUTABLE), 'stub');
  const installs: string[] = [];
  const teams: Array<string | null | undefined> = [];
  const install = (
    options: { installedTeam?: string | null },
    plan: { fingerprint: string },
  ): InstalledBundle => {
    installs.push(plan.fingerprint);
    teams.push(options.installedTeam);
    return {
      installed: app,
      bundleId: DEFAULT_BUNDLE_ID,
      executablePath: join(app, 'Contents/MacOS', DEFAULT_EXECUTABLE),
      fingerprint: plan.fingerprint,
      cdHash: '9999888877776666',
      codesignSummary: 'Identifier=com.stitchwire.app | CDHash=9999888877776666',
    };
  };
  return {
    work,
    sourceFile,
    app,
    installs,
    teams,
    install,
    cleanup: () => rmSync(root, { recursive: true, force: true }),
  };
}

describe('macOS bundle build inputs, fingerprint and currency', () => {
  test('the fingerprint changes with the launcher source, version, compiler flags and icon, and only with them', () => {
    const s = bundleStand();
    try {
      const icon = join(s.work, 'icon.svg');
      writeFileSync(icon, '<svg xmlns="http://www.w3.org/2000/svg"/>');
      const base = { sourceFile: s.sourceFile, version: '1.0.0', iconPath: icon };
      const before = planBundle(base).fingerprint;
      expect(planBundle(base).fingerprint).toBe(before);
      expect(planBundle({ ...base, identity: 'another signer' }).fingerprint).toBe(before);
      expect(planBundle({ ...base, version: '1.0.1' }).fingerprint).not.toBe(before);
      expect(planBundle({ ...base, extraCFlags: ['-DEXTRA'] }).fingerprint).not.toBe(before);
      writeFileSync(icon, '<svg xmlns="http://www.w3.org/2000/svg" width="2"/>');
      expect(planBundle(base).fingerprint).not.toBe(before);
      writeFileSync(icon, '<svg xmlns="http://www.w3.org/2000/svg"/>');
      writeFileSync(s.sourceFile, 'int main(void) { return 1; }\n');
      expect(planBundle(base).fingerprint).not.toBe(before);
    } finally {
      s.cleanup();
    }
  });

  test('the fingerprint of fixed inputs is pinned: the signing team is not part of it, so installed bundles stay current', () => {
    const s = bundleStand();
    try {
      const icon = join(s.work, 'icon.svg');
      writeFileSync(icon, '<svg xmlns="http://www.w3.org/2000/svg"/>');
      // The value every bundle built from these inputs records. A change here rebuilds — and re-asks
      // Local Network permission on — every installed Mac, so it is a decision, never a side effect.
      expect(planBundle({ sourceFile: s.sourceFile, version: '1.0.0', iconPath: icon }).fingerprint).toBe(
        'fe4b74fb71c49c42b6505235b849e92fa06b1c45a74c2869b725cdf815019e5f',
      );
    } finally {
      s.cleanup();
    }
  });

  test('a rebuild keeps the installed bundle’s team: ensure passes it on, and a built bundle of another team is refused', () => {
    const s = bundleStand();
    try {
      const options = { installDir: s.work, sourceFile: s.sourceFile, version: '1.0.0' };
      const plan = planBundle(options);
      const deps = { verify: () => validDetails, readFingerprint: () => 'stale', install: s.install };
      ensureSignedBundle(options, deps);
      ensureSignedBundle({ ...options, force: true }, deps);
      ensureSignedBundle(options, {
        ...deps,
        verify: () => {
          throw new Error('codesign --verify: invalid signature');
        },
      });
      expect(s.teams).toEqual([validDetails.teamIdentifier, validDetails.teamIdentifier, null]);

      const built = (teamIdentifier: string) => ({
        verify: () => ({ ...validDetails, teamIdentifier }),
        readFingerprint: () => plan.fingerprint,
      });
      expect(() => checkBuiltBundle(s.app, plan, 'TEAM123456', built('OTHER12345'))).toThrow(
        'the new bundle is signed by team OTHER12345, the installed one by team TEAM123456',
      );
      expect(() => checkBuiltBundle(s.app, plan, 'TEAM123456', built('TEAM123456'))).not.toThrow();
      expect(() => checkBuiltBundle(s.app, plan, null, built('OTHER12345'))).not.toThrow();
      expect(() =>
        checkBuiltBundle(s.app, plan, null, { ...built('TEAM123456'), readFingerprint: () => 'other' }),
      ).toThrow(`records fingerprint other, expected ${plan.fingerprint}`);
    } finally {
      s.cleanup();
    }
  });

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

  test('a changed launcher source under a still-valid old signature is rebuilt without --force', () => {
    const s = bundleStand();
    try {
      const options = { installDir: s.work, sourceFile: s.sourceFile, version: '1.0.0' };
      let recorded: string | null = planBundle(options).fingerprint;
      const deps = { verify: () => validDetails, readFingerprint: () => recorded, install: s.install };

      const current = ensureSignedBundle(options, deps);
      expect(current).toMatchObject({ state: 'current', cdHash: validDetails.cdHash, fingerprint: recorded });
      expect(s.installs).toHaveLength(0);

      writeFileSync(s.sourceFile, 'int main(void) { return 3; }\n');
      const changed = ensureSignedBundle(options, deps);
      expect(changed.state).toBe('installed');
      expect(changed.state === 'installed' && changed.reason).toContain(`installed fingerprint ${recorded}`);
      expect(s.installs).toEqual([planBundle(options).fingerprint]);

      // A bundle built before fingerprints existed records none and is rebuilt.
      recorded = null;
      const legacy = ensureSignedBundle(options, deps);
      expect(legacy.state === 'installed' && legacy.reason).toContain('installed fingerprint none');

      // A new version alone also rebuilds.
      recorded = planBundle(options).fingerprint;
      expect(ensureSignedBundle(options, deps).state).toBe('current');
      expect(ensureSignedBundle({ ...options, version: '1.0.1' }, deps).state).toBe('installed');
    } finally {
      s.cleanup();
    }
  });

  test('a rebuild names its reason: failed verification, missing executable or --force', () => {
    const s = bundleStand();
    try {
      const options = { installDir: s.work, sourceFile: s.sourceFile, version: '1.0.0' };
      const recorded = planBundle(options).fingerprint;
      const broken = ensureSignedBundle(options, {
        verify: () => {
          throw new Error('codesign --verify: a sealed resource is missing or invalid');
        },
        readFingerprint: () => recorded,
        install: s.install,
      });
      expect(broken.state === 'installed' && broken.reason).toBe(
        'installed bundle failed verification: codesign --verify: a sealed resource is missing or invalid',
      );

      const deps = { verify: () => validDetails, readFingerprint: () => recorded, install: s.install };
      const forced = ensureSignedBundle({ ...options, force: true }, deps);
      expect(forced.state === 'installed' && forced.reason).toBe('forced');

      rmSync(join(s.app, 'Contents/MacOS', DEFAULT_EXECUTABLE));
      const missing = ensureSignedBundle(options, deps);
      expect(missing.state === 'installed' && missing.reason).toContain('does not exist');
      expect(s.installs).toHaveLength(3);
    } finally {
      s.cleanup();
    }
  });

  test('Info.plist sets background agent identity, icon and Local Network scope only', () => {
    const plist = buildInfoPlist({ version: '1.2.3' });
    expect(plist).toMatchObject({
      CFBundleIdentifier: DEFAULT_BUNDLE_ID,
      CFBundleName: 'StitchWire',
      CFBundleDisplayName: 'StitchWire',
      CFBundleExecutable: DEFAULT_EXECUTABLE,
      CFBundleIconFile: 'AppIcon',
      CFBundleShortVersionString: '1.2.3',
      CFBundleVersion: '1.2.3',
      LSBackgroundOnly: true,
    });
    expect(typeof plist.NSLocalNetworkUsageDescription).toBe('string');
    expect(plist.NSAppleEventsUsageDescription).toBeUndefined();
    expect(plist.NSMicrophoneUsageDescription).toBeUndefined();
  });

  test('default brand mascot icon exists and frames into an Apple squircle SVG', () => {
    expect(existsSync(DEFAULT_BRAND_ICON)).toBe(true);
    const svg = framedBrandIconSvg(DEFAULT_BRAND_ICON);
    expect(svg).toContain('clipPath id="squircle"');
    expect(svg).toContain('data:image/png;base64,');
    expect(resolveIconSource().bytes.toString()).toBe(svg);
    if (isDarwin) {
      const resources = mkdtempSync(join(tmpdir(), 'stitchwire-icns-test-'));
      try {
        buildIcns(resources, resolveIconSource());
        const icnsPath = join(resources, 'AppIcon.icns');
        expect(existsSync(icnsPath)).toBe(true);
        expect(readFileSync(icnsPath).subarray(0, 4).toString('ascii')).toBe('icns');
      } finally {
        rmSync(resources, { recursive: true, force: true });
      }
    }
  });

  test('com.stitchwire.agent.plist template runs through StitchWire.app with Umask 63 and --config', () => {
    const xml = readFileSync(PLIST_PATH, 'utf8');
    expect(xml).toContain('<key>AssociatedBundleIdentifiers</key>');
    expect(xml).toContain(`<string>${DEFAULT_BUNDLE_ID}</string>`);
    expect(xml).toContain(
      '<string>/Users/USERNAME/Applications/StitchWire.app/Contents/MacOS/stitchwire-launcher</string>',
    );
    expect(xml).toContain('<string>/Users/USERNAME/.bun/bin/bun</string>');
    expect(xml).toContain('<string>/Users/USERNAME/.local/bin/stitchwire</string>');
    expect(xml).toContain('<string>--config</string>');
    expect(xml).toContain('<key>Umask</key>');
    expect(xml).toContain('<integer>63</integer>');
    // A machine without a Developer ID is told how to run without the launcher.
    expect(xml.replace(/\s+/g, ' ')).toContain('delete the stitchwire-launcher line from ProgramArguments');
    if (isDarwin) {
      runStrict(['plutil', '-lint', PLIST_PATH], 'plutil -lint');
    }
  });

  test('the default launcher source is the contrib one', () => {
    expect(DEFAULT_LAUNCHER_SOURCE).toBe(join(ROOT, 'contrib/launchd/stitchwire-launcher.c'));
  });
});

describe('staging: each run owns only its candidate, and a failed rollback is kept for recovery', () => {
  test('a refused build removes its own candidate and leaves another run’s candidate in place', () => {
    const work = mkdtempSync(join(tmpdir(), 'stitchwire-staging-'));
    try {
      const sourceFile = join(work, 'launcher.c');
      writeFileSync(sourceFile, 'int main(void) { return 0; }\n');
      const stagingRoot = join(work, 'StitchWire.app.install.noindex');
      const other = join(stagingRoot, 'candidate-other-run');
      mkdirSync(join(other, 'Candidate.app'), { recursive: true });
      expect(() =>
        installSignedBundle({ installDir: work, sourceFile, version: '1.0.0', identity: '-' }, undefined, {
          ls: noopLs,
        }),
      ).toThrow(/fail-closed/);
      expect(readdirSync(stagingRoot)).toEqual(['candidate-other-run']);
      expect(existsSync(join(other, 'Candidate.app'))).toBe(true);

      // With no other candidate left, the run removes the staging root as well.
      rmSync(other, { recursive: true });
      expect(() =>
        installSignedBundle({ installDir: work, sourceFile, version: '1.0.0', identity: '-' }, undefined, {
          ls: noopLs,
        }),
      ).toThrow(/fail-closed/);
      expect(existsSync(stagingRoot)).toBe(false);
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  });

  test('an AggregateError from the build is an ordinary failure: no recovery marker, and the next run proceeds', () => {
    const work = mkdtempSync(join(tmpdir(), 'stitchwire-aggregate-'));
    try {
      const installed = join(work, 'Installed.app');
      mkdirSync(installed);
      const foreign = new AggregateError(
        [new Error('icon'), new Error('codesign')],
        'two build steps failed',
      );
      expect(() =>
        replaceThroughStaging(
          installed,
          () => {
            throw foreign;
          },
          () => {},
          { ls: noopLs },
        ),
      ).toThrow('two build steps failed');
      expect(existsSync(`${installed}.install.noindex`)).toBe(false);
      let built = false;
      expect(() =>
        replaceThroughStaging(
          installed,
          () => {
            built = true;
            throw new Error('stop after the build ran');
          },
          () => {},
          { ls: noopLs },
        ),
      ).toThrow('stop after the build ran');
      expect(built).toBe(true);
      expect(new BundleRollbackFailed([], 'x')).toBeInstanceOf(AggregateError);
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  });

  test('a failed rollback keeps the candidate with a recovery marker, and the next run refuses to touch it', () => {
    const work = mkdtempSync(join(tmpdir(), 'stitchwire-recovery-'));
    try {
      const installed = join(work, 'Installed.app');
      mkdirSync(installed);
      writeFileSync(join(installed, 'version.txt'), 'old');
      let exchanges = 0;
      const exchange = (staged: string, target: string) => {
        exchanges += 1;
        if (exchanges === 2) throw new Error('rollback exchange failed');
        // A stand-in swap: the old bundle moves into the candidate, the new one into place.
        const hold = `${target}.hold`;
        mkdirSync(hold);
        writeFileSync(join(hold, 'version.txt'), readFileSync(join(target, 'version.txt')));
        writeFileSync(join(target, 'version.txt'), readFileSync(join(staged, 'version.txt')));
        writeFileSync(join(staged, 'version.txt'), readFileSync(join(hold, 'version.txt')));
        rmSync(hold, { recursive: true });
      };
      let verifications = 0;
      const verify = () => {
        verifications += 1;
        if (verifications === 2) throw new Error('post-swap verification failed');
      };
      const build = (staged: string) => {
        mkdirSync(staged);
        writeFileSync(join(staged, 'version.txt'), 'new');
      };
      expect(() => replaceThroughStaging(installed, build, verify, { exchange, ls: noopLs })).toThrow(
        /rollback failed; the previous bundle is at/,
      );

      const stagingRoot = `${installed}.install.noindex`;
      const [kept] = readdirSync(stagingRoot);
      const keptDir = join(stagingRoot, kept ?? '');
      expect(readFileSync(join(keptDir, RECOVERY_MARKER), 'utf8')).toContain('post-swap verification failed');
      expect(readFileSync(join(keptDir, 'Candidate.app/version.txt'), 'utf8')).toBe('old');

      let rebuilt = false;
      expect(() =>
        replaceThroughStaging(
          installed,
          () => {
            rebuilt = true;
          },
          () => {},
          { exchange, ls: noopLs },
        ),
      ).toThrow(/kept for recovery/);
      expect(rebuilt).toBe(false);
      expect(readdirSync(stagingRoot)).toEqual([kept ?? '']);
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  });

  test('resolveStagingRoot moves watched Applications staging to ~/Library/Caches/<bundle-id>/install.noindex on matching st_dev without pre-creating directories', () => {
    const root = mkdtempSync(join(tmpdir(), 'stitchwire-staging-root-'));
    const work = join(root, 'work.noindex');
    const fakeApps = join(work, 'Applications');
    const cachesDir = join(work, 'Library', 'Caches');
    mkdirSync(fakeApps, { recursive: true });
    mkdirSync(cachesDir, { recursive: true });
    try {
      const installed = join(fakeApps, 'StitchWire.app');

      // Matching st_dev on watched Applications dir resolves to cachesDir/<bundle-id>/install.noindex without mkdir.
      const resolved = resolveStagingRoot(installed, DEFAULT_BUNDLE_ID, {
        watchedDirs: [fakeApps, '/Applications'],
        cachesDir,
        deviceId: () => 42,
      });
      expect(resolved).toBe(join(cachesDir, DEFAULT_BUNDLE_ID, 'install.noindex'));
      expect(existsSync(join(cachesDir, DEFAULT_BUNDLE_ID))).toBe(false);

      // Mismatched st_dev falls back to <installed>.install.noindex without creating cache dirs.
      const crossVol = resolveStagingRoot(installed, DEFAULT_BUNDLE_ID, {
        watchedDirs: [fakeApps],
        cachesDir,
        deviceId: (targetPath) => (targetPath.startsWith(cachesDir) ? 10 : 20),
      });
      expect(crossVol).toBe(`${installed}.install.noindex`);
      expect(existsSync(join(cachesDir, DEFAULT_BUNDLE_ID))).toBe(false);

      // Unwatched directory or missing/invalid bundleId falls back to <installed>.install.noindex.
      const unwatched = join(work, 'CustomApps', 'StitchWire.app');
      expect(
        resolveStagingRoot(unwatched, DEFAULT_BUNDLE_ID, {
          watchedDirs: [fakeApps],
          cachesDir,
          deviceId: () => 42,
        }),
      ).toBe(`${unwatched}.install.noindex`);
      expect(
        resolveStagingRoot(installed, undefined, {
          watchedDirs: [fakeApps],
          cachesDir,
          deviceId: () => 42,
        }),
      ).toBe(`${installed}.install.noindex`);
      expect(
        resolveStagingRoot(installed, '../escape', {
          watchedDirs: [fakeApps],
          cachesDir,
          deviceId: () => 42,
        }),
      ).toBe(`${installed}.install.noindex`);

      // Full replaceThroughStaging uses the cache staging root, preserves recovery checks in both
      // cache and legacy fallback roots, keeps sibling candidates, and removes empty cache dirs.
      mkdirSync(installed);
      writeFileSync(join(installed, 'version.txt'), 'old');
      const seenStaged: string[] = [];
      const events: string[] = [];
      const exchange = (staged: string, target: string) => {
        events.push('exchange');
        const hold = `${target}.hold`;
        mkdirSync(hold);
        writeFileSync(join(hold, 'version.txt'), readFileSync(join(target, 'version.txt')));
        writeFileSync(join(target, 'version.txt'), readFileSync(join(staged, 'version.txt')));
        writeFileSync(join(staged, 'version.txt'), readFileSync(join(hold, 'version.txt')));
        rmSync(hold, { recursive: true });
      };
      replaceThroughStaging(
        installed,
        (staged) => {
          seenStaged.push(staged);
          mkdirSync(staged);
          writeFileSync(join(staged, 'version.txt'), 'new');
        },
        (path) => {
          events.push(`verify:${path === installed ? 'installed' : 'staged'}`);
        },
        {
          bundleId: DEFAULT_BUNDLE_ID,
          staging: { watchedDirs: [fakeApps], cachesDir, deviceId: () => 42 },
          exchange,
          ls: {
            unregister: (path) =>
              events.push(
                `unregister:${path === installed ? 'installed' : `staged(exists=${existsSync(path)})`}`,
              ),
            register: (path) => events.push(`register:${path === installed ? 'installed' : path}`),
          },
        },
      );
      expect(seenStaged).toHaveLength(1);
      expect(
        seenStaged[0]?.startsWith(join(cachesDir, DEFAULT_BUNDLE_ID, 'install.noindex', 'candidate-')),
      ).toBe(true);
      expect(seenStaged[0]?.endsWith('/Candidate.app')).toBe(true);
      expect(existsSync(join(cachesDir, DEFAULT_BUNDLE_ID))).toBe(false);
      expect(existsSync(cachesDir)).toBe(true);
      expect(existsSync(`${installed}.install.noindex`)).toBe(false);
      expect(readFileSync(join(installed, 'version.txt'), 'utf8')).toBe('new');
      expect(events).toEqual([
        'verify:staged',
        'unregister:installed',
        'exchange',
        'verify:installed',
        'unregister:staged(exists=true)',
        'register:installed',
      ]);

      // Failed build after creating Candidate.app still unregisters staged before removing work dir.
      const abortedUnregistered: Array<{ path: string; existedOnDisk: boolean }> = [];
      expect(() =>
        replaceThroughStaging(
          installed,
          (staged) => {
            mkdirSync(staged);
            throw new Error('codesign failed mid-build');
          },
          () => {},
          {
            bundleId: DEFAULT_BUNDLE_ID,
            staging: { watchedDirs: [fakeApps], cachesDir, deviceId: () => 42 },
            exchange,
            ls: {
              unregister: (path) => abortedUnregistered.push({ path, existedOnDisk: existsSync(path) }),
              register: () => {},
            },
          },
        ),
      ).toThrow('codesign failed mid-build');
      expect(abortedUnregistered).toHaveLength(1);
      expect(abortedUnregistered[0]?.path.endsWith('/Candidate.app')).toBe(true);
      expect(abortedUnregistered[0]?.existedOnDisk).toBe(true);
      expect(existsSync(join(cachesDir, DEFAULT_BUNDLE_ID))).toBe(false);

      // Recovery marker in the legacy fallback root still refuses installs even when staging targets cache.
      const legacyRecovery = join(`${installed}.install.noindex`, 'candidate-legacy');
      mkdirSync(legacyRecovery, { recursive: true });
      writeFileSync(join(legacyRecovery, RECOVERY_MARKER), 'previous rollback failed\n');
      expect(() =>
        replaceThroughStaging(
          installed,
          () => {
            throw new Error('must not build over legacy recovery');
          },
          () => {},
          {
            bundleId: DEFAULT_BUNDLE_ID,
            staging: { watchedDirs: [fakeApps], cachesDir, deviceId: () => 42 },
            ls: noopLs,
          },
        ),
      ).toThrow(/kept for recovery/);
      expect(existsSync(join(cachesDir, DEFAULT_BUNDLE_ID))).toBe(false);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});

describe.if(isDarwin)('atomic bundle swap and recorded fingerprint (macOS)', () => {
  test('atomic install enforces lsregister -u/-f order across swap, exchange error, rollback recovery (outside rollback try), and fresh install', () => {
    const root = mkdtempSync(join(tmpdir(), 'stitchwire-swap-'));
    const work = join(root, 'work.noindex');
    mkdirSync(work);
    try {
      const installed = join(work, 'Installed.app');
      const staged = join(work, 'Staged.app');
      mkdirSync(installed, { recursive: true });
      mkdirSync(staged, { recursive: true });
      writeFileSync(join(installed, 'version.txt'), 'old');
      writeFileSync(join(staged, 'version.txt'), 'new');

      // 1. Exchange failure restores LS registration for installed and never masks the primary error even if register throws.
      const exchangeFailTrace: string[] = [];
      expect(() =>
        installVerifiedBundle(
          staged,
          installed,
          () => exchangeFailTrace.push('verify'),
          () => {
            exchangeFailTrace.push('exchange:throw');
            throw new Error('injected exchange ENOSPC');
          },
          {
            unregister: (p) => exchangeFailTrace.push(`unregister:${p === installed ? 'installed' : p}`),
            register: (p) => {
              exchangeFailTrace.push(`register:${p === installed ? 'installed' : p}`);
              throw new Error('lsregister failed during recovery');
            },
          },
        ),
      ).toThrow('injected exchange ENOSPC');
      expect(exchangeFailTrace).toEqual([
        'verify',
        'unregister:installed',
        'exchange:throw',
        'register:installed',
      ]);

      // 2. Post-swap verify failure rolls back and re-registers installed outside rollback try (register throw != BundleRollbackFailed).
      let calls = 0;
      const rollbackTrace: string[] = [];
      let thrown: unknown = null;
      try {
        installVerifiedBundle(
          staged,
          installed,
          () => {
            calls += 1;
            rollbackTrace.push(`verify:${calls}`);
            if (calls === 2) throw new Error('corrupted post-swap signature');
          },
          (s, t) => {
            rollbackTrace.push('exchange');
            exchangeBundles(s, t);
          },
          {
            unregister: (p) => rollbackTrace.push(`unregister:${p === installed ? 'installed' : 'staged'}`),
            register: (p) => {
              rollbackTrace.push(`register:${p === installed ? 'installed' : 'staged'}`);
              throw new Error('lsregister recovery failure must not trigger BundleRollbackFailed');
            },
          },
        );
      } catch (err) {
        thrown = err;
      }
      expect(thrown).toBeInstanceOf(Error);
      expect(thrown).not.toBeInstanceOf(BundleRollbackFailed);
      expect((thrown as Error).message).toContain('corrupted post-swap signature');
      expect(rollbackTrace).toEqual([
        'verify:1',
        'unregister:installed',
        'exchange',
        'verify:2',
        'exchange',
        'register:installed',
      ]);
      expect(readFileSync(join(installed, 'version.txt'), 'utf8')).toBe('old');
      expect(readFileSync(join(staged, 'version.txt'), 'utf8')).toBe('new');

      // 3. Successful atomic replacement unregisters installed before swap, displaced staged while on disk before rmSync, then registers installed.
      const successTrace: string[] = [];
      installVerifiedBundle(
        staged,
        installed,
        (p) => successTrace.push(`verify:${p === installed ? 'installed' : 'staged'}`),
        (s, t) => {
          successTrace.push('exchange');
          exchangeBundles(s, t);
        },
        {
          unregister: (p) =>
            successTrace.push(
              `unregister:${p === installed ? 'installed' : `staged(exists=${existsSync(p)})`}`,
            ),
          register: (p) =>
            successTrace.push(
              `register:${p === installed ? `installed(stagedGone=${!existsSync(staged)})` : p}`,
            ),
        },
      );
      expect(successTrace).toEqual([
        'verify:staged',
        'unregister:installed',
        'exchange',
        'verify:installed',
        'unregister:staged(exists=true)',
        'register:installed(stagedGone=true)',
      ]);
      expect(existsSync(staged)).toBe(false);
      expect(readFileSync(join(installed, 'version.txt'), 'utf8')).toBe('new');

      // 4. Fresh install (no prior installed bundle) skips pre-swap unregister, unregisters staged path, and registers installed.
      const freshInstalled = join(work, 'Fresh.app');
      const freshStaged = join(work, 'FreshStaged.app');
      mkdirSync(freshStaged, { recursive: true });
      writeFileSync(join(freshStaged, 'version.txt'), 'fresh');
      const freshTrace: string[] = [];
      installVerifiedBundle(
        freshStaged,
        freshInstalled,
        (p) => freshTrace.push(`verify:${p === freshInstalled ? 'installed' : 'staged'}`),
        undefined,
        {
          unregister: (p) => freshTrace.push(`unregister:${p === freshStaged ? 'staged' : p}`),
          register: (p) => freshTrace.push(`register:${p === freshInstalled ? 'installed' : p}`),
        },
      );
      expect(freshTrace).toEqual([
        'verify:staged',
        'verify:installed',
        'unregister:staged',
        'register:installed',
      ]);
      expect(readFileSync(join(freshInstalled, 'version.txt'), 'utf8')).toBe('fresh');
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('a refused exchange names the errno renameatx_np returned', () => {
    const work = mkdtempSync(join(tmpdir(), 'stitchwire-errno-'));
    try {
      expect(() => exchangeBundles(join(work, 'absent-a.app'), join(work, 'absent-b.app'))).toThrow(
        /renameatx_np: ENOENT/,
      );
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  });

  test('the Info.plist the build writes records the fingerprint the plan gives, and ensure reads it back', () => {
    const s = bundleStand();
    try {
      const options = { installDir: s.work, sourceFile: s.sourceFile, version: '1.0.0' };
      writeFileSync(
        join(s.app, 'Contents/Info.plist'),
        '<?xml version="1.0" encoding="UTF-8"?>\n<plist version="1.0"><dict><key>CFBundleVersion</key><string>0</string></dict></plist>\n',
      );
      expect(readBundleFingerprint(s.app)).toBeNull();
      writeInfoPlist(join(s.app, 'Contents'), planBundle(options));
      expect(readBundleFingerprint(s.app)).toBe(planBundle(options).fingerprint);
      const deps = { verify: () => validDetails, install: s.install };
      expect(ensureSignedBundle(options, deps).state).toBe('current');
      writeFileSync(s.sourceFile, 'int main(void) { return 4; }\n');
      expect(ensureSignedBundle(options, deps).state).toBe('installed');
      expect(() => readBundleFingerprint(join(s.work, 'Absent.app'))).toThrow(
        /couldn’t be opened|no such file/i,
      );
    } finally {
      s.cleanup();
    }
  });

  test('packageSignedBundleArchive packs arm64/x64 archives, invokes notarytool + stapler when profiled, and verifies round-trip', async () => {
    expect(archCFlags('arm64')).toEqual(['-arch', 'arm64']);
    expect(archCFlags('x64')).toEqual(['-arch', 'x86_64']);
    expect(() => notarizeAndStapleBundle('/tmp/StitchWire.app', '   ')).toThrow(/non-empty keychain profile/);

    const work = mkdtempSync(join(tmpdir(), 'stitchwire-archive-test-'));
    try {
      const sourceFile = join(work, 'launcher.c');
      writeFileSync(sourceFile, 'int main(void) { return 0; }\n');
      const outArchive = join(work, 'out/stitchwire-app-1.0.0.darwin-x64.tar.gz');
      const calls: Array<{ argv: string[]; env?: Record<string, string | undefined> }> = [];
      let seenHardened: { hardenedRuntime?: boolean; timestamp?: boolean } | undefined;
      let seenCFlags: string[] = [];
      let builtPath = '';
      let verifiedPath = '';
      const unregistered: Array<{ path: string; existedOnDisk: boolean }> = [];
      const result = await packageSignedBundleArchive(
        {
          arch: 'x64',
          outArchive,
          notarizeProfile: 'test-notary-profile',
          sourceFile,
          version: '1.0.0',
        },
        {
          build: (dest, plan, _id, _team, opts) => {
            builtPath = dest;
            seenHardened = opts;
            seenCFlags = plan.cflags;
            mkdirSync(join(dest, 'Contents/MacOS'), { recursive: true });
            writeFileSync(join(dest, 'Contents/MacOS', plan.executable), 'stub');
            return validDetails;
          },
          verify: (appPath, expectedId) => {
            verifiedPath = appPath;
            expect(expectedId).toBe(DEFAULT_BUNDLE_ID);
            expect(existsSync(join(appPath, 'Contents/MacOS', DEFAULT_EXECUTABLE))).toBe(true);
            return validDetails;
          },
          run: (argv, label, env) => {
            calls.push({ argv, env });
            if (argv[0] === 'tar') {
              const res = Bun.spawnSync(argv, {
                env: { ...process.env, ...env },
                stdout: 'pipe',
                stderr: 'pipe',
              });
              if (res.exitCode !== 0) throw new Error(`${label}: ${res.stderr.toString()}`);
            }
            return '';
          },
          unregister: (appPath) => {
            unregistered.push({ path: appPath, existedOnDisk: existsSync(appPath) });
          },
        },
      );
      expect(seenHardened).toEqual({ hardenedRuntime: true, timestamp: true });
      expect(seenCFlags).toContain('-arch');
      expect(seenCFlags).toContain('x86_64');
      expect(result.notarized).toBe(true);
      expect(result.arch).toBe('x64');
      expect(existsSync(outArchive)).toBe(true);
      expect(builtPath.endsWith('/stage.noindex/StitchWire.app')).toBe(true);
      expect(verifiedPath.endsWith('/verify.noindex/StitchWire.app')).toBe(true);
      expect(unregistered).toEqual([{ path: builtPath, existedOnDisk: true }]);
      expect(calls.map((c) => c.argv.slice(0, 3))).toEqual([
        ['ditto', '-c', '-k'],
        ['xcrun', 'notarytool', 'submit'],
        ['xcrun', 'stapler', 'staple'],
        ['xcrun', 'stapler', 'validate'],
        ['tar', '-czf', expect.any(String)],
        ['tar', '-xzf', expect.any(String)],
      ]);
      expect(calls[0]?.argv[5]?.endsWith('/notarize.noindex/bundle.zip')).toBe(true);
      expect(calls[1]?.argv).toContain('--keychain-profile');
      expect(calls[1]?.argv).toContain('test-notary-profile');
      expect(calls[4]?.env).toEqual({ COPYFILE_DISABLE: '1' });

      // If stapler validate fails after staple ran, unregister still runs in finally while the bundle exists.
      const failedUnregistered: string[] = [];
      const fakeApp = join(work, 'fail.noindex', 'StitchWire.app');
      mkdirSync(fakeApp, { recursive: true });
      expect(() =>
        notarizeAndStapleBundle(
          fakeApp,
          'test-notary-profile',
          (argv) => {
            if (argv[0] === 'xcrun' && argv[2] === 'validate') throw new Error('stapler validate failed');
            return '';
          },
          (appPath) => {
            expect(existsSync(appPath)).toBe(true);
            failedUnregistered.push(appPath);
          },
        ),
      ).toThrow('stapler validate failed');
      expect(failedUnregistered).toEqual([fakeApp]);
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  });

  test('case-only bundle rename on APFS normalizes directory casing, preserves team and rolls back on failure', () => {
    const work = mkdtempSync(join(tmpdir(), 'stitchwire-case-'));
    try {
      const sourceFile = join(work, 'launcher.c');
      writeFileSync(sourceFile, 'int main(void) { return 0; }\n');
      // Lowercase entry collides with StitchWire.app on case-insensitive APFS.
      const wrongCase = join(work, 'stitchwire.app');
      mkdirSync(join(wrongCase, 'Contents/MacOS'), { recursive: true });
      writeFileSync(join(wrongCase, 'Contents/MacOS', DEFAULT_EXECUTABLE), 'old-stub');
      const expectedTarget = join(work, 'StitchWire.app');

      // ensureSignedBundle detects the wrong on-disk casing even when fingerprint matches, and preserves team.
      const options = { installDir: work, sourceFile, version: '1.0.0' };
      const plan = planBundle(options);
      const seenTeams: Array<string | null | undefined> = [];
      const ensured = ensureSignedBundle(options, {
        verify: () => validDetails,
        readFingerprint: () => plan.fingerprint,
        install: (opts) => {
          seenTeams.push(opts.installedTeam);
          return {
            installed: expectedTarget,
            bundleId: DEFAULT_BUNDLE_ID,
            executablePath: join(expectedTarget, 'Contents/MacOS', DEFAULT_EXECUTABLE),
            fingerprint: plan.fingerprint,
            cdHash: validDetails.cdHash,
            codesignSummary: 'ok',
          };
        },
      });
      expect(ensured.state).toBe('installed');
      expect(ensured.state === 'installed' && ensured.reason).toContain('stitchwire.app');
      expect(seenTeams).toEqual([validDetails.teamIdentifier]);

      // Failed verification during case-normalizing install restores the original directory name,
      // calls -u before renameSync and best-effort -f on rollback outside the rollback try.
      const stageWork = join(work, 'stage.noindex');
      mkdirSync(stageWork, { recursive: true });
      const badStaged = join(stageWork, 'CandidateBad.app');
      mkdirSync(join(badStaged, 'Contents/MacOS'), { recursive: true });
      writeFileSync(join(badStaged, 'Contents/MacOS', DEFAULT_EXECUTABLE), 'bad-stub');
      let badCalls = 0;
      const caseRollbackTrace: string[] = [];
      let caseThrown: unknown = null;
      try {
        installVerifiedBundle(
          badStaged,
          expectedTarget,
          () => {
            badCalls += 1;
            caseRollbackTrace.push(`verify:${badCalls}`);
            if (badCalls === 2) throw new Error('post-swap verification refused');
          },
          undefined,
          {
            unregister: (p) => caseRollbackTrace.push(`unregister:${p}`),
            register: (p) => {
              caseRollbackTrace.push(`register:${p}`);
              throw new Error('lsregister throw must not cause BundleRollbackFailed');
            },
          },
        );
      } catch (err) {
        caseThrown = err;
      }
      expect(caseThrown).toBeInstanceOf(Error);
      expect(caseThrown).not.toBeInstanceOf(BundleRollbackFailed);
      expect((caseThrown as Error).message).toContain('post-swap verification refused');
      expect(caseRollbackTrace).toEqual([
        'verify:1',
        `unregister:${wrongCase}`,
        'verify:2',
        `register:${wrongCase}`,
      ]);
      expect(findInstalledEntryName(expectedTarget)).toBe('stitchwire.app');
      expect(readFileSync(join(wrongCase, 'Contents/MacOS', DEFAULT_EXECUTABLE), 'utf8')).toBe('old-stub');

      // Successful case-normalizing install produces exact on-disk casing StitchWire.app, unregisters old case before rename,
      // unregisters backup before removal, and registers canonical StitchWire.app.
      const goodStaged = join(stageWork, 'CandidateGood.app');
      mkdirSync(join(goodStaged, 'Contents/MacOS'), { recursive: true });
      writeFileSync(join(goodStaged, 'Contents/MacOS', DEFAULT_EXECUTABLE), 'new-stub');
      const caseTrace: string[] = [];
      installVerifiedBundle(goodStaged, expectedTarget, (p) => caseTrace.push(`verify:${p}`), undefined, {
        unregister: (p) => caseTrace.push(`unregister:${p}(exists=${existsSync(p)})`),
        register: (p) => caseTrace.push(`register:${p}(backupGone=${!existsSync(`${goodStaged}.prev`)})`),
      });
      expect(caseTrace).toEqual([
        `verify:${goodStaged}`,
        `unregister:${wrongCase}(exists=true)`,
        `verify:${expectedTarget}`,
        `unregister:${goodStaged}.prev(exists=true)`,
        `register:${expectedTarget}(backupGone=true)`,
      ]);
      expect(existsSync(`${goodStaged}.prev`)).toBe(false);
      expect(findInstalledEntryName(expectedTarget)).toBe('StitchWire.app');
      expect(readdirSync(work)).toContain('StitchWire.app');
      expect(readdirSync(work)).not.toContain('stitchwire.app');
      expect(readFileSync(join(expectedTarget, 'Contents/MacOS', DEFAULT_EXECUTABLE), 'utf8')).toBe(
        'new-stub',
      );
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  });
});
