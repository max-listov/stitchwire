import { afterAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, readdirSync, readFileSync, realpathSync } from 'node:fs';
import { join } from 'node:path';
import { LSREGISTER_PATH } from 'stitchkit/service-host/macos';
import { defaultFsOps, type FsOps } from '../scripts/installer/install.ts';
import { MACOS_APP_BUNDLE_ID } from '../scripts/installer/macos-launchservices.ts';
import { type ProcessRunner, runProcess } from '../scripts/installer/process.ts';
import {
  appLeftovers,
  buildSignedAppArchive,
  type InstallStand,
  installStand,
  invokeInstallerDirect,
  isDarwin,
  leftovers,
  release,
  resealed,
  soleEntry,
} from './install-stand.ts';

const PREV_APP_BACKUP_RE = /^StitchWire\.app\.prev\.[0-9a-f]+\.noindex$/;
const isPrevAppPath = (value: string): boolean =>
  /\.prev\.[0-9a-f]+\.noindex(?:\/|$)/.test(value);
const isInstallAppPath = (value: string): boolean =>
  /\.install\.[0-9a-f]+\.noindex(?:\/|$)/.test(value);

describe('standalone installer macOS .app rollback and fault injection', () => {
  const s: InstallStand = installStand();
  afterAll(() => s.close());

  test.if(isDarwin)(
    '.app rollback where removing the replaced bundle fails keeps the backup un-nested and reports it truthfully',
    async () => {
      const prefix = join(s.work, 'app-rm-fail-prefix');
      const appDir = join(s.work, 'app-rm-fail-apps');
      const scratch = join(s.work, 'app-rm-fail-tmp');
      mkdirSync(scratch, { recursive: true });

      const v1 = buildSignedAppArchive(s.work, 'app-rm-v1', '0.99.1', 'test-fp-old-rm');
      s.published = resealed(release('0.99.1'), (text) => text, {
        [v1.archiveName]: v1.archiveBytes,
      });
      expect(
        (
          await invokeInstallerDirect(s, {
            prefix,
            env: { STITCHWIRE_APP_DIR: appDir },
            args: ['--with-macos-app'],
          })
        ).exitCode,
      ).toBe(0);
      const before = s.installed(prefix);

      const v2 = buildSignedAppArchive(s.work, 'app-rm-v2', '0.99.2', 'test-fp-new-rm');
      s.published = resealed(release('0.99.2'), (text) => text, {
        [v2.archiveName]: v2.archiveBytes,
      });

      const appDest = join(appDir, 'StitchWire.app');
      const runner: ProcessRunner = async (argv, options) => {
        if (argv[0] === 'codesign' && argv[argv.length - 1] === appDest) {
          return {
            exitCode: 1,
            signalCode: null,
            stdout: '',
            stderr: 'injected fail',
            timedOut: false,
            aborted: false,
          };
        }
        return runProcess(argv, options);
      };
      const fsOps: FsOps = {
        ...defaultFsOps,
        rmSync(path, options) {
          if (String(path) === appDest) throw new Error('injected app rmSync failure');
          return defaultFsOps.rmSync(path, options);
        },
      };

      const failed = await invokeInstallerDirect(s, {
        prefix,
        env: { STITCHWIRE_APP_DIR: appDir, TMPDIR: scratch },
        args: ['--with-macos-app'],
        deps: { fsOps, runner },
      });
      expect(failed.exitCode).toBe(1);
      expect(failed.stderr).not.toContain('the previous installation was put back');
      expect(failed.stderr).toContain(appDest);

      const keptName = soleEntry(appLeftovers(appDir), 'preserved .app backup');
      expect(keptName).toMatch(PREV_APP_BACKUP_RE);
      const appPrevPath = join(appDir, keptName);
      expect(failed.stderr).toContain(appPrevPath);
      expect(readdirSync(appDest).some((name) => isPrevAppPath(name))).toBe(false);
      expect(readFileSync(join(appPrevPath, 'Contents/Info.plist'), 'utf8')).toContain(
        'test-fp-old-rm',
      );
      expect(readFileSync(join(appDest, 'Contents/Info.plist'), 'utf8')).toContain(
        'test-fp-new-rm',
      );
      expect(s.installed(prefix)).toEqual(before);
      expect(leftovers(prefix)).toEqual([]);
      expect(readdirSync(scratch)).toEqual([]);
    },
  );

  test.if(isDarwin)(
    '.app rollback where moving the backup back fails preserves backup, guards against APFS nesting, and handles unreadable appDir EACCES',
    async () => {
      const prefix = join(s.work, 'app-mv-fail-prefix');
      const appDir = join(s.work, 'app-mv-fail-apps');
      const scratch = join(s.work, 'app-mv-fail-tmp');
      mkdirSync(scratch, { recursive: true });

      const v1 = buildSignedAppArchive(s.work, 'app-mv-v1', '0.99.1', 'test-fp-old-mv');
      s.published = resealed(release('0.99.1'), (text) => text, {
        [v1.archiveName]: v1.archiveBytes,
      });
      expect(
        (
          await invokeInstallerDirect(s, {
            prefix,
            env: { STITCHWIRE_APP_DIR: appDir },
            args: ['--with-macos-app'],
          })
        ).exitCode,
      ).toBe(0);
      const before = s.installed(prefix);

      const v2 = buildSignedAppArchive(s.work, 'app-mv-v2', '0.99.2', 'test-fp-new-mv');
      s.published = resealed(release('0.99.2'), (text) => text, {
        [v2.archiveName]: v2.archiveBytes,
      });

      const appDest = join(appDir, 'StitchWire.app');
      const failPostSwapCodesign =
        (targetDest: string): ProcessRunner =>
        async (argv, options) => {
          if (argv[0] === 'codesign' && argv[argv.length - 1] === targetDest) {
            return {
              exitCode: 1,
              signalCode: null,
              stdout: '',
              stderr: 'injected fail',
              timedOut: false,
              aborted: false,
            };
          }
          return runProcess(argv, options);
        };
      const fsOps: FsOps = {
        ...defaultFsOps,
        renameSync(oldPath, newPath) {
          if (isPrevAppPath(String(oldPath))) {
            throw new Error('injected .app restore rename failure');
          }
          return defaultFsOps.renameSync(oldPath, newPath);
        },
      };

      const failed = await invokeInstallerDirect(s, {
        prefix,
        env: { STITCHWIRE_APP_DIR: appDir, TMPDIR: scratch },
        args: ['--with-macos-app'],
        deps: { fsOps, runner: failPostSwapCodesign(appDest) },
      });
      expect(failed.exitCode).toBe(1);
      expect(failed.stderr).not.toContain('the previous installation was put back');
      expect(failed.stderr).toContain(appDest);
      expect(existsSync(appDest)).toBe(false);

      const keptName = soleEntry(appLeftovers(appDir), 'preserved .app backup');
      expect(keptName).toMatch(PREV_APP_BACKUP_RE);
      const appPrevPath = join(appDir, keptName);
      expect(failed.stderr).toContain(appPrevPath);
      expect(readFileSync(join(appPrevPath, 'Contents/Info.plist'), 'utf8')).toContain(
        'test-fp-old-mv',
      );
      expect(s.installed(prefix)).toEqual(before);
      expect(leftovers(prefix)).toEqual([]);
      expect(readdirSync(scratch)).toEqual([]);

      // APFS non-nesting guard: concurrent mismatched-case `stitchwire.app` blocks rename and preserves backup.
      const guardPrefix = join(s.work, 'app-apfs-guard-prefix');
      const guardAppDir = join(s.work, 'app-apfs-guard-apps');
      s.published = resealed(release('0.99.1'), (text) => text, {
        [v1.archiveName]: v1.archiveBytes,
      });
      expect(
        (
          await invokeInstallerDirect(s, {
            prefix: guardPrefix,
            env: { STITCHWIRE_APP_DIR: guardAppDir },
            args: ['--with-macos-app'],
          })
        ).exitCode,
      ).toBe(0);
      s.published = resealed(release('0.99.2'), (text) => text, {
        [v2.archiveName]: v2.archiveBytes,
      });
      const guardDest = join(guardAppDir, 'StitchWire.app');
      let restoreAttempted = false;
      const guardFsOps: FsOps = {
        ...defaultFsOps,
        rmSync(path, options) {
          defaultFsOps.rmSync(path, options);
          if (String(path) === guardDest) mkdirSync(join(guardAppDir, 'stitchwire.app'));
        },
        renameSync(oldPath, newPath) {
          if (isPrevAppPath(String(oldPath))) restoreAttempted = true;
          return defaultFsOps.renameSync(oldPath, newPath);
        },
      };
      const guarded = await invokeInstallerDirect(s, {
        prefix: guardPrefix,
        env: { STITCHWIRE_APP_DIR: guardAppDir },
        args: ['--with-macos-app'],
        deps: { fsOps: guardFsOps, runner: failPostSwapCodesign(guardDest) },
      });
      expect(guarded.exitCode).toBe(1);
      expect(restoreAttempted).toBe(false);
      expect(guarded.stderr).not.toContain('the previous installation was put back');
      expect(appLeftovers(guardAppDir)).toHaveLength(1);

      // Unreadable appDir (`readdirSync` throws EACCES) during rollback fails closed as occupied, preserves backup, restores CLI/sidecar.
      const eaccesPrefix = join(s.work, 'app-eacces-prefix');
      const eaccesAppDir = join(s.work, 'app-eacces-apps');
      const eaccesScratch = join(s.work, 'app-eacces-tmp');
      mkdirSync(eaccesScratch, { recursive: true });
      s.published = resealed(release('0.99.1'), (text) => text, {
        [v1.archiveName]: v1.archiveBytes,
      });
      expect(
        (
          await invokeInstallerDirect(s, {
            prefix: eaccesPrefix,
            env: { STITCHWIRE_APP_DIR: eaccesAppDir },
            args: ['--with-macos-app'],
          })
        ).exitCode,
      ).toBe(0);
      const eaccesBefore = s.installed(eaccesPrefix);
      s.published = resealed(release('0.99.2'), (text) => text, {
        [v2.archiveName]: v2.archiveBytes,
      });
      const eaccesDest = join(eaccesAppDir, 'StitchWire.app');
      let removedAppInRollback = false;
      const eaccesFsOps: FsOps = {
        ...defaultFsOps,
        rmSync(path, options) {
          if (String(path) === eaccesDest) removedAppInRollback = true;
          return defaultFsOps.rmSync(path, options);
        },
        readdirSync: Object.assign((path: Parameters<FsOps['readdirSync']>[0]) => {
          if (removedAppInRollback && String(path) === eaccesAppDir) {
            throw Object.assign(new Error('permission denied'), { code: 'EACCES' });
          }
          return defaultFsOps.readdirSync(path);
        }, defaultFsOps.readdirSync),
      };
      const eaccesRes = await invokeInstallerDirect(s, {
        prefix: eaccesPrefix,
        env: { STITCHWIRE_APP_DIR: eaccesAppDir, TMPDIR: eaccesScratch },
        args: ['--with-macos-app'],
        deps: { fsOps: eaccesFsOps, runner: failPostSwapCodesign(eaccesDest) },
      });
      expect(eaccesRes.exitCode).toBe(1);
      expect(eaccesRes.stderr).not.toContain('the previous installation was put back');
      expect(eaccesRes.stderr).toContain('rollback did not complete');
      expect(s.installed(eaccesPrefix)).toEqual(eaccesBefore);
      expect(appLeftovers(eaccesAppDir)).toHaveLength(1);
      expect(leftovers(eaccesPrefix)).toEqual([]);
      expect(readdirSync(eaccesScratch)).toEqual([]);
    },
  );

  test.if(isDarwin)(
    'interruption right after backing up StitchWire.app restores cleanly, retains backup if restore fails, and preserves live app if backup move fails',
    async () => {
      const v1 = buildSignedAppArchive(
        s.work,
        'app-window-v1',
        '0.99.1',
        'test-fp-old-win',
      );
      const v2 = buildSignedAppArchive(
        s.work,
        'app-window-v2',
        '0.99.2',
        'test-fp-new-win',
      );
      const rel1 = resealed(release('0.99.1'), (text) => text, {
        [v1.archiveName]: v1.archiveBytes,
      });
      const rel2 = resealed(release('0.99.2'), (text) => text, {
        [v2.archiveName]: v2.archiveBytes,
      });

      for (const [mode, expectedExit] of [
        ['term-after-backup', 143],
        ['fail-staged-move', 1],
        ['fail-backup-move', 1],
      ] as const) {
        const prefix = join(s.work, `app-win-${mode}-prefix`);
        const appDir = join(s.work, `app-win-${mode}-apps`);
        const scratch = join(s.work, `app-win-${mode}-tmp`);
        mkdirSync(scratch, { recursive: true });

        s.published = rel1;
        expect(
          (
            await invokeInstallerDirect(s, {
              prefix,
              env: { STITCHWIRE_APP_DIR: appDir },
              args: ['--with-macos-app'],
            })
          ).exitCode,
        ).toBe(0);
        const before = s.installed(prefix);

        const controller = new AbortController();
        const fsOps: FsOps = {
          ...defaultFsOps,
          renameSync(oldPath, newPath) {
            const oldStr = String(oldPath);
            const newStr = String(newPath);
            if (mode === 'term-after-backup' && isPrevAppPath(newStr)) {
              defaultFsOps.renameSync(oldPath, newPath);
              controller.abort(new Error('SIGTERM'));
              return;
            }
            if (mode === 'fail-staged-move' && isInstallAppPath(oldStr)) {
              throw new Error('injected staged .app move failure');
            }
            if (mode === 'fail-backup-move' && isPrevAppPath(newStr)) {
              throw new Error('injected backup .app move failure');
            }
            return defaultFsOps.renameSync(oldPath, newPath);
          },
        };

        s.published = rel2;
        const stopped = await invokeInstallerDirect(s, {
          prefix,
          env: { STITCHWIRE_APP_DIR: appDir, TMPDIR: scratch },
          args: ['--with-macos-app'],
          deps: { fsOps },
          signal: controller.signal,
        });
        expect({ mode, exitCode: stopped.exitCode }).toEqual({
          mode,
          exitCode: expectedExit,
        });
        expect(stopped.stderr).toContain('the previous installation was put back');
        expect(
          readFileSync(join(appDir, 'StitchWire.app/Contents/Info.plist'), 'utf8'),
        ).toContain('test-fp-old-win');
        expect(s.installed(prefix)).toEqual(before);
        expect(leftovers(prefix)).toEqual([]);
        expect(appLeftovers(appDir)).toEqual([]);
        expect(readdirSync(scratch)).toEqual([]);
      }

      // TERM right after backup AND restoring appPrev -> appOrigPath fails.
      const prefix = join(s.work, 'app-win-restore-fail-prefix');
      const appDir = join(s.work, 'app-win-restore-fail-apps');
      const scratch = join(s.work, 'app-win-restore-fail-tmp');
      mkdirSync(scratch, { recursive: true });

      s.published = rel1;
      expect(
        (
          await invokeInstallerDirect(s, {
            prefix,
            env: { STITCHWIRE_APP_DIR: appDir },
            args: ['--with-macos-app'],
          })
        ).exitCode,
      ).toBe(0);
      const before = s.installed(prefix);

      const controller = new AbortController();
      const fsOps: FsOps = {
        ...defaultFsOps,
        renameSync(oldPath, newPath) {
          const oldStr = String(oldPath);
          const newStr = String(newPath);
          if (isPrevAppPath(newStr)) {
            defaultFsOps.renameSync(oldPath, newPath);
            controller.abort(new Error('SIGTERM'));
            return;
          }
          if (isPrevAppPath(oldStr)) {
            throw new Error('injected .app restore failure');
          }
          return defaultFsOps.renameSync(oldPath, newPath);
        },
      };

      s.published = rel2;
      const failed = await invokeInstallerDirect(s, {
        prefix,
        env: { STITCHWIRE_APP_DIR: appDir, TMPDIR: scratch },
        args: ['--with-macos-app'],
        deps: { fsOps },
        signal: controller.signal,
      });
      expect(failed.exitCode).toBe(143);
      expect(failed.stderr).not.toContain('the previous installation was put back');
      expect(failed.stderr).toContain(join(appDir, 'StitchWire.app'));
      expect(existsSync(join(appDir, 'StitchWire.app'))).toBe(false);

      const keptName = soleEntry(appLeftovers(appDir), 'preserved .app backup');
      expect(keptName).toMatch(PREV_APP_BACKUP_RE);
      const appPrevPath = join(appDir, keptName);
      expect(failed.stderr).toContain(appPrevPath);
      expect(readFileSync(join(appPrevPath, 'Contents/Info.plist'), 'utf8')).toContain(
        'test-fp-old-win',
      );
      expect(s.installed(prefix)).toEqual(before);
      expect(leftovers(prefix)).toEqual([]);
      expect(readdirSync(scratch)).toEqual([]);
    },
  );

  test.if(isDarwin)(
    'failing ditto or pre-swap codesign during copyAppBesideDestination cleans StitchWire.app.install.<hex>.noindex with zero leftovers; post-commit lsregister abort preserves 143',
    async () => {
      const v1 = buildSignedAppArchive(
        s.work,
        'app-stage-cleanup-v1',
        '0.99.1',
        'test-fp-stage-clean',
      );
      s.published = resealed(release('0.99.1'), (text) => text, {
        [v1.archiveName]: v1.archiveBytes,
      });

      for (const failAt of ['ditto', 'staged-codesign'] as const) {
        const prefix = join(s.work, `app-stage-clean-${failAt}-prefix`);
        const appDir = join(s.work, `app-stage-clean-${failAt}-apps`);
        const scratch = join(s.work, `app-stage-clean-${failAt}-tmp`);
        mkdirSync(scratch, { recursive: true });

        const runner: ProcessRunner = async (argv, options) => {
          if (failAt === 'ditto' && argv[0] === 'ditto') {
            return {
              exitCode: 1,
              signalCode: null,
              stdout: '',
              stderr: 'ditto fail',
              timedOut: false,
              aborted: false,
            };
          }
          if (
            failAt === 'staged-codesign' &&
            argv[0] === 'codesign' &&
            argv.some((arg) => isInstallAppPath(arg))
          ) {
            return {
              exitCode: 1,
              signalCode: null,
              stdout: '',
              stderr: 'codesign fail',
              timedOut: false,
              aborted: false,
            };
          }
          return runProcess(argv, options);
        };

        const failed = await invokeInstallerDirect(s, {
          prefix,
          env: { STITCHWIRE_APP_DIR: appDir, TMPDIR: scratch },
          args: ['--with-macos-app'],
          deps: { runner },
        });
        expect({ failAt, exitCode: failed.exitCode }).toEqual({ failAt, exitCode: 1 });
        expect(appLeftovers(appDir)).toEqual([]);
        expect(leftovers(prefix)).toEqual([]);
        expect(readdirSync(scratch)).toEqual([]);
      }

      // Post-commit lsregister receiving SIGTERM preserves exit code 143 when registration is enabled.
      const prefix = join(s.work, 'app-lsregister-abort-prefix');
      const appDir = join(s.work, 'app-lsregister-abort-apps');
      const controller = new AbortController();
      const runner: ProcessRunner = async (argv, options) => {
        if (argv[0] === LSREGISTER_PATH) {
          controller.abort(new Error('SIGTERM'));
          return {
            exitCode: null,
            signalCode: 'SIGTERM',
            stdout: '',
            stderr: '',
            timedOut: false,
            aborted: true,
          };
        }
        return runProcess(argv, options);
      };
      const aborted = await invokeInstallerDirect(s, {
        prefix,
        env: { STITCHWIRE_APP_DIR: appDir, STITCHWIRE_SKIP_LAUNCHSERVICES: '0' },
        args: ['--with-macos-app'],
        deps: { runner },
        signal: controller.signal,
      });
      expect(aborted.exitCode).toBe(143);
    },
  );

  test.if(isDarwin)(
    'STITCHWIRE_SKIP_LAUNCHSERVICES=1 skips lsregister while 0 or unset enforces pre-swap -u, pre-rm backup -u, post-commit -f, cache staging and rollback -f recovery',
    async () => {
      const v1 = buildSignedAppArchive(
        s.work,
        'app-ls-toggle-v1',
        '0.99.1',
        'test-fp-ls-toggle-v1',
      );
      const v2 = buildSignedAppArchive(
        s.work,
        'app-ls-toggle-v2',
        '0.99.2',
        'test-fp-ls-toggle-v2',
      );
      s.published = resealed(release('0.99.1'), (text) => text, {
        [v1.archiveName]: v1.archiveBytes,
      });

      const lsCalls: Array<readonly string[]> = [];
      const dittoTargets: string[] = [];
      const recordingRunner: ProcessRunner = async (argv, options) => {
        if (argv[0] === LSREGISTER_PATH) {
          lsCalls.push([...argv]);
          return {
            exitCode: 0,
            signalCode: null,
            stdout: '',
            stderr: '',
            timedOut: false,
            aborted: false,
          };
        }
        if (argv[0] === 'ditto' && argv[2] !== undefined) {
          dittoTargets.push(argv[2]);
        }
        return runProcess(argv, options);
      };

      // Default stand env sets STITCHWIRE_SKIP_LAUNCHSERVICES=1: zero lsregister invocations.
      const skipDir = join(s.work, 'app-ls-skip-apps');
      const skipped = await invokeInstallerDirect(s, {
        prefix: join(s.work, 'app-ls-skip-prefix'),
        env: { STITCHWIRE_APP_DIR: skipDir },
        args: ['--with-macos-app'],
        deps: { runner: recordingRunner },
      });
      expect(skipped.exitCode).toBe(0);
      expect(lsCalls).toEqual([]);

      // Explicit STITCHWIRE_SKIP_LAUNCHSERVICES=0 on fresh install registers the installed bundle via lsregister -f.
      const zeroDir = join(s.work, 'app-ls-zero-apps');
      const withZero = await invokeInstallerDirect(s, {
        prefix: join(s.work, 'app-ls-zero-prefix'),
        env: { STITCHWIRE_APP_DIR: zeroDir, STITCHWIRE_SKIP_LAUNCHSERVICES: '0' },
        args: ['--with-macos-app'],
        deps: { runner: recordingRunner },
      });
      expect(withZero.exitCode).toBe(0);
      expect(lsCalls).toEqual([
        [LSREGISTER_PATH, '-f', realpathSync(join(zeroDir, 'StitchWire.app'))],
      ]);

      // Unset STITCHWIRE_SKIP_LAUNCHSERVICES with mismatched on-disk casing unregisters old case before swap,
      // unregisters displaced backup before removal, then registers canonical path.
      lsCalls.length = 0;
      const caseDir = join(s.work, 'app-ls-case-apps');
      mkdirSync(caseDir, { recursive: true });
      const wrongCase = join(caseDir, 'stitchwire.app');
      expect(
        Bun.spawnSync(['ditto', v1.fakeApp, wrongCase], {
          stdout: 'pipe',
          stderr: 'pipe',
        }).exitCode,
      ).toBe(0);
      const wrongCaseReal = realpathSync(wrongCase);
      const withUnset = await invokeInstallerDirect(s, {
        prefix: join(s.work, 'app-ls-case-prefix'),
        env: { STITCHWIRE_APP_DIR: caseDir, STITCHWIRE_SKIP_LAUNCHSERVICES: undefined },
        args: ['--with-macos-app'],
        deps: { runner: recordingRunner },
      });
      expect(withUnset.exitCode).toBe(0);
      expect(lsCalls).toHaveLength(3);
      expect(lsCalls[0]).toEqual([LSREGISTER_PATH, '-u', wrongCaseReal]);
      expect(lsCalls[1]?.[0]).toBe(LSREGISTER_PATH);
      expect(lsCalls[1]?.[1]).toBe('-u');
      expect(isPrevAppPath(lsCalls[1]?.[2] ?? '')).toBe(true);
      expect(lsCalls[2]).toEqual([
        LSREGISTER_PATH,
        '-f',
        realpathSync(join(caseDir, 'StitchWire.app')),
      ]);

      // Watched $HOME/Applications stages and backs up in $HOME/Library/Caches/com.stitchwire.app/install.noindex,
      // cleans up empty cache dirs, and unregisters before swap + backup before removal.
      lsCalls.length = 0;
      dittoTargets.length = 0;
      const watchedHome = join(s.work, 'watched-ls-home');
      const watchedApps = join(watchedHome, 'Applications');
      const watchedCaches = join(watchedHome, 'Library', 'Caches');
      const watchedPrefix = join(s.work, 'watched-ls-prefix');
      mkdirSync(watchedApps, { recursive: true });
      mkdirSync(watchedCaches, { recursive: true });
      const cacheStagingPrefix = join(
        watchedCaches,
        MACOS_APP_BUNDLE_ID,
        'install.noindex',
      );
      expect(
        (
          await invokeInstallerDirect(s, {
            prefix: watchedPrefix,
            env: {
              HOME: watchedHome,
              STITCHWIRE_APP_DIR: watchedApps,
              STITCHWIRE_SKIP_LAUNCHSERVICES: '0',
            },
            args: ['--with-macos-app'],
            deps: { runner: recordingRunner },
          })
        ).exitCode,
      ).toBe(0);
      expect(dittoTargets.some((target) => target.startsWith(cacheStagingPrefix))).toBe(
        true,
      );
      expect(existsSync(join(watchedCaches, MACOS_APP_BUNDLE_ID))).toBe(false);
      expect(appLeftovers(watchedApps)).toEqual([]);

      // Upgrading v1 -> v2 in watched $HOME/Applications uses cache backup + pre-swap -u + pre-rm backup -u + post-commit -f.
      lsCalls.length = 0;
      dittoTargets.length = 0;
      s.published = resealed(release('0.99.2'), (text) => text, {
        [v2.archiveName]: v2.archiveBytes,
      });
      const watchedDestReal = realpathSync(join(watchedApps, 'StitchWire.app'));
      const upgraded = await invokeInstallerDirect(s, {
        prefix: watchedPrefix,
        env: {
          HOME: watchedHome,
          STITCHWIRE_APP_DIR: watchedApps,
          STITCHWIRE_SKIP_LAUNCHSERVICES: '0',
        },
        args: ['--with-macos-app'],
        deps: { runner: recordingRunner },
      });
      expect(upgraded.exitCode).toBe(0);
      expect(dittoTargets.some((target) => target.startsWith(cacheStagingPrefix))).toBe(
        true,
      );
      expect(lsCalls).toHaveLength(3);
      expect(lsCalls[0]).toEqual([LSREGISTER_PATH, '-u', watchedDestReal]);
      expect(lsCalls[1]?.[0]).toBe(LSREGISTER_PATH);
      expect(lsCalls[1]?.[1]).toBe('-u');
      expect((lsCalls[1]?.[2] ?? '').startsWith(realpathSync(watchedCaches))).toBe(true);
      expect(isPrevAppPath(lsCalls[1]?.[2] ?? '')).toBe(true);
      expect(lsCalls[2]).toEqual([LSREGISTER_PATH, '-f', watchedDestReal]);
      expect(existsSync(join(watchedCaches, MACOS_APP_BUNDLE_ID))).toBe(false);
      expect(appLeftovers(watchedApps)).toEqual([]);

      // Rollback after post-swap codesign failure re-registers restored bundle via best-effort -f without masking failure.
      lsCalls.length = 0;
      const v3 = buildSignedAppArchive(
        s.work,
        'ls-toggle-v3',
        '0.99.3',
        'test-fp-ls-toggle-v3',
      );
      s.published = resealed(release('0.99.3'), (text) => text, {
        [v3.archiveName]: v3.archiveBytes,
      });
      const watchedDest = join(watchedApps, 'StitchWire.app');
      const rollbackRunner: ProcessRunner = async (argv, options) => {
        if (argv[0] === LSREGISTER_PATH) {
          lsCalls.push([...argv]);
          if (argv[1] === '-f') throw new Error('transient lsregister recovery error');
          return {
            exitCode: 0,
            signalCode: null,
            stdout: '',
            stderr: '',
            timedOut: false,
            aborted: false,
          };
        }
        if (argv[0] === 'codesign' && argv[argv.length - 1] === watchedDest) {
          return {
            exitCode: 1,
            signalCode: null,
            stdout: '',
            stderr: 'injected fail',
            timedOut: false,
            aborted: false,
          };
        }
        return runProcess(argv, options);
      };
      const rolledBack = await invokeInstallerDirect(s, {
        prefix: watchedPrefix,
        env: {
          HOME: watchedHome,
          STITCHWIRE_APP_DIR: watchedApps,
          STITCHWIRE_SKIP_LAUNCHSERVICES: '0',
        },
        args: ['--with-macos-app'],
        deps: { runner: rollbackRunner },
      });
      expect(rolledBack.exitCode).toBe(1);
      expect(rolledBack.stderr).toContain('the previous installation was put back');
      expect(readFileSync(join(watchedDest, 'Contents/Info.plist'), 'utf8')).toContain(
        'test-fp-ls-toggle-v2',
      );
      expect(lsCalls).toEqual([
        [LSREGISTER_PATH, '-u', watchedDestReal],
        [LSREGISTER_PATH, '-f', watchedDestReal],
      ]);
      expect(existsSync(join(watchedCaches, MACOS_APP_BUNDLE_ID))).toBe(false);
    },
  );
});
