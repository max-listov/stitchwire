import { afterAll, describe, expect, test } from 'bun:test';
import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  renameSync,
  symlinkSync,
  unlinkSync,
} from 'node:fs';
import { join } from 'node:path';
import { defaultFsOps, type FsOps } from '../scripts/installer/install.ts';
import { type ProcessRunner, runProcess } from '../scripts/installer/process.ts';
import {
  type InstallStand,
  installStand,
  invokeInstallerDirect,
  isDarwin,
  leftovers,
  modeOf,
  release,
  resealed,
  soleEntry,
} from './install-stand.ts';
import { fieldsOf } from './narrow.ts';

describe('standalone installer file/sidecar rollback and fault injection', () => {
  const s: InstallStand = installStand();
  afterAll(() => s.close());

  test.if(isDarwin)(
    'a run stopped between replacing the binary and its sidecar puts the previous pair back (fail and SIGTERM, upgrade and fresh)',
    async () => {
      for (const mode of ['fail', 'term'] as const) {
        const prefix = join(s.work, `between-${mode}`);
        s.published = release('0.99.1');
        expect((await invokeInstallerDirect(s, { prefix })).exitCode).toBe(0);
        const before = s.installed(prefix);

        const controller = new AbortController();
        const fsOps: FsOps = {
          ...defaultFsOps,
          renameSync(oldPath, newPath) {
            const oldStr = String(oldPath);
            const newStr = String(newPath);
            if (newStr.endsWith('.node') && oldStr.includes('.install.')) {
              if (mode === 'term') {
                controller.abort(new Error('SIGTERM'));
                throw new Error('interrupted by SIGTERM');
              }
              throw new Error('injected sidecar swap failure');
            }
            return defaultFsOps.renameSync(oldPath, newPath);
          },
        };

        s.published = release('0.99.8');
        const stopped = await invokeInstallerDirect(s, {
          prefix,
          deps: { fsOps },
          signal: controller.signal,
        });
        expect({ mode, exitCode: stopped.exitCode }).toEqual({
          mode,
          exitCode: mode === 'term' ? 143 : 1,
        });
        expect(stopped.stderr).toContain('the previous installation was put back');
        expect(s.installed(prefix)).toEqual(before);
        expect(leftovers(prefix)).toEqual([]);

        // Without a previous installation, rolling back removes the newly swapped binary.
        const fresh = join(s.work, `between-${mode}-fresh`);
        const freshController = new AbortController();
        const freshFsOps: FsOps = {
          ...defaultFsOps,
          renameSync(oldPath, newPath) {
            const oldStr = String(oldPath);
            const newStr = String(newPath);
            if (newStr.endsWith('.node') && oldStr.includes('.install.')) {
              if (mode === 'term') {
                freshController.abort(new Error('SIGTERM'));
                throw new Error('interrupted by SIGTERM');
              }
              throw new Error('injected fresh sidecar swap failure');
            }
            return defaultFsOps.renameSync(oldPath, newPath);
          },
        };
        const freshStopped = await invokeInstallerDirect(s, {
          prefix: fresh,
          deps: { fsOps: freshFsOps },
          signal: freshController.signal,
        });
        expect(freshStopped.exitCode).toBe(mode === 'term' ? 143 : 1);
        expect(s.installed(fresh)).toEqual({ binary: null, sidecar: null });
        expect(leftovers(fresh)).toEqual([]);
      }
    },
  );

  test('failed CLI rollback preserves the previous backup, names it truthfully on stderr and cleans staging files', async () => {
    const prefix = join(s.work, 'rollback-fail-cli');
    const scratch = join(s.work, 'rollback-fail-cli-tmp');
    mkdirSync(scratch, { recursive: true });

    const prev = release('0.99.1');
    s.published = prev;
    expect((await invokeInstallerDirect(s, { prefix })).exitCode).toBe(0);
    expect(s.installed(prefix).binary).toBe(prev.binary);

    // Fail both installing the new CLI and restoring the saved CLI backup.
    const fsOps: FsOps = {
      ...defaultFsOps,
      renameSync(oldPath, newPath) {
        const oldStr = String(oldPath);
        const newStr = String(newPath);
        if (
          newStr.endsWith('/bin/stitchwire') &&
          (oldStr.includes('.install.') || oldStr.includes('.prev.'))
        ) {
          throw new Error('injected CLI rename failure');
        }
        return defaultFsOps.renameSync(oldPath, newPath);
      },
    };

    s.published = release('0.99.8');
    const failed = await invokeInstallerDirect(s, {
      prefix,
      env: { TMPDIR: scratch },
      deps: { fsOps },
    });
    expect(failed.exitCode).toBe(1);
    expect(failed.stderr).not.toContain('the previous installation was put back');
    expect(failed.stderr).toContain(join(prefix, 'bin/stitchwire'));

    const prevBackups = readdirSync(join(prefix, 'bin')).filter((name) =>
      /^stitchwire\.prev\.[0-9a-f]+$/.test(name),
    );
    const backupPath = join(prefix, 'bin', soleEntry(prevBackups, 'CLI backup'));
    expect(failed.stderr).toContain(backupPath);
    expect(readFileSync(backupPath, 'utf8')).toBe(prev.binary);
    expect(leftovers(prefix)).toEqual(prevBackups);
    expect(readdirSync(scratch)).toEqual([]);
  });

  test.if(isDarwin)(
    'failed CLI rollback after sidecar failure keeps CLI backup, restores sidecar, handles fresh rm failure, and survives EACCES during rollback',
    async () => {
      const prefix = join(s.work, 'rollback-fail-pair');
      const scratch = join(s.work, 'rollback-fail-pair-tmp');
      mkdirSync(scratch, { recursive: true });
      const prev = release('0.99.1');
      s.published = prev;
      expect((await invokeInstallerDirect(s, { prefix })).exitCode).toBe(0);
      const before = s.installed(prefix);

      const next = release('0.99.8');
      s.published = next;

      const upgradeFsOps: FsOps = {
        ...defaultFsOps,
        renameSync(oldPath, newPath) {
          const oldStr = String(oldPath);
          const newStr = String(newPath);
          if (newStr.endsWith('.node') && oldStr.includes('.install.')) {
            throw new Error('injected sidecar swap failure');
          }
          if (newStr.endsWith('/bin/stitchwire') && oldStr.includes('.prev.')) {
            throw new Error('injected CLI restore failure');
          }
          return defaultFsOps.renameSync(oldPath, newPath);
        },
      };

      const failed = await invokeInstallerDirect(s, {
        prefix,
        env: { TMPDIR: scratch },
        deps: { fsOps: upgradeFsOps },
      });
      expect(failed.exitCode).toBe(1);
      expect(failed.stderr).not.toContain('the previous installation was put back');
      expect(failed.stderr).toContain(join(prefix, 'bin/stitchwire'));
      expect(s.installed(prefix)).toEqual({
        binary: next.binary,
        sidecar: before.sidecar,
      });

      const prevBackups = readdirSync(join(prefix, 'bin')).filter((name) =>
        /^stitchwire\.prev\.[0-9a-f]+$/.test(name),
      );
      const backupPath = join(prefix, 'bin', soleEntry(prevBackups, 'CLI backup'));
      expect(failed.stderr).toContain(backupPath);
      expect(readFileSync(backupPath, 'utf8')).toBe(prev.binary);
      expect(leftovers(prefix)).toEqual(prevBackups);
      expect(readdirSync(scratch)).toEqual([]);

      // Fresh-install case: sidecar swap fails and removing newly placed bin/stitchwire fails.
      const fresh = join(s.work, 'rollback-fail-fresh');
      const freshScratch = join(s.work, 'rollback-fail-fresh-tmp');
      mkdirSync(freshScratch, { recursive: true });
      const freshBin = join(fresh, 'bin/stitchwire');
      const freshFsOps: FsOps = {
        ...upgradeFsOps,
        rmSync(path, options) {
          if (String(path) === freshBin) throw new Error('injected rmSync failure');
          return defaultFsOps.rmSync(path, options);
        },
      };
      const freshFailed = await invokeInstallerDirect(s, {
        prefix: fresh,
        env: { TMPDIR: freshScratch },
        deps: { fsOps: freshFsOps },
      });
      expect(freshFailed.exitCode).toBe(1);
      expect(freshFailed.stderr).not.toContain('the previous installation was put back');
      expect(freshFailed.stderr).toContain(freshBin);
      expect(freshFailed.stderr).not.toContain('backup preserved');
      expect(s.installed(fresh)).toEqual({ binary: next.binary, sidecar: null });
      expect(leftovers(fresh)).toEqual([]);
      expect(readdirSync(freshScratch)).toEqual([]);

      // EACCES inspecting CLI backup during rollback must not abort restoring the sidecar, cleaning staging, or emitting the report.
      const eaccesPrefix = join(s.work, 'rollback-eacces-prefix');
      const eaccesScratch = join(s.work, 'rollback-eacces-tmp');
      mkdirSync(eaccesScratch, { recursive: true });
      s.published = prev;
      expect((await invokeInstallerDirect(s, { prefix: eaccesPrefix })).exitCode).toBe(0);
      const eaccesBefore = s.installed(eaccesPrefix);
      s.published = next;

      let sidecarSwapFailed = false;
      const eaccesFsOps: FsOps = {
        ...defaultFsOps,
        renameSync(oldPath, newPath) {
          if (
            String(newPath).endsWith('.node') &&
            String(oldPath).includes('.install.')
          ) {
            sidecarSwapFailed = true;
            throw new Error('injected sidecar swap failure');
          }
          return defaultFsOps.renameSync(oldPath, newPath);
        },
        lstatSync: Object.assign((path: Parameters<FsOps['lstatSync']>[0]) => {
          if (sidecarSwapFailed && String(path).includes('/bin/stitchwire.prev.')) {
            const err = Object.assign(new Error('permission denied'), { code: 'EACCES' });
            throw err;
          }
          return defaultFsOps.lstatSync(path);
        }, defaultFsOps.lstatSync),
      };
      const eaccesRes = await invokeInstallerDirect(s, {
        prefix: eaccesPrefix,
        env: { TMPDIR: eaccesScratch },
        deps: { fsOps: eaccesFsOps },
      });
      expect(eaccesRes.exitCode).toBe(1);
      expect(eaccesRes.stderr).not.toContain('the previous installation was put back');
      expect(eaccesRes.stderr).toContain('rollback did not complete');
      expect(eaccesRes.stderr).toContain(join(eaccesPrefix, 'bin/stitchwire'));
      expect(s.installed(eaccesPrefix).sidecar).toBe(eaccesBefore.sidecar);
      const keptEacces = readdirSync(join(eaccesPrefix, 'bin')).filter((n) =>
        /^stitchwire\.prev\.[0-9a-f]+$/.test(n),
      );
      expect(keptEacces).toHaveLength(1);
      expect(eaccesRes.stderr).toContain(
        join(eaccesPrefix, 'bin', soleEntry(keptEacces, 'EACCES backup')),
      );
      expect(leftovers(eaccesPrefix)).toEqual(keptEacces);
      expect(readdirSync(eaccesScratch)).toEqual([]);
    },
  );

  test('rolls back an upgrade and never prints ready: when post-swap mode verification fails', async () => {
    const prefix = join(s.work, 'postswap-mode-fail-prefix');
    const scratch = join(s.work, 'postswap-mode-fail-tmp');
    mkdirSync(scratch, { recursive: true });

    const prev = release('0.99.1');
    s.published = prev;
    expect((await invokeInstallerDirect(s, { prefix })).exitCode).toBe(0);
    const before = s.installed(prefix);
    const binPath = join(prefix, 'bin/stitchwire');
    const sidecarPath = join(prefix, `native/darwin-${process.arch}.node`);

    const stagedBinFds = new Set<number>();
    const fsOps: FsOps = {
      ...defaultFsOps,
      openSync(path, flags, mode) {
        const fd = defaultFsOps.openSync(path, flags, mode);
        if (String(path).includes('/bin/stitchwire.install.')) stagedBinFds.add(fd);
        return fd;
      },
      fchmodSync(fd, mode) {
        return defaultFsOps.fchmodSync(fd, stagedBinFds.has(fd) ? 0o644 : mode);
      },
      closeSync(fd) {
        stagedBinFds.delete(fd);
        return defaultFsOps.closeSync(fd);
      },
    };

    s.published = release('0.99.2');
    const failed = await invokeInstallerDirect(s, {
      prefix,
      env: { TMPDIR: scratch },
      deps: { fsOps },
    });
    expect(failed.exitCode).toBe(1);
    expect(failed.stderr).toContain('the previous installation was put back');
    expect(failed.stderr).toContain('0644');
    expect(failed.stderr).toContain('0755');
    expect(failed.stdout).not.toContain('ready:');
    expect(failed.stderr).not.toContain('ready:');

    expect(s.installed(prefix)).toEqual(before);
    expect(lstatSync(binPath).isFile()).toBe(true);
    expect(modeOf(binPath)).toBe(0o755);
    if (isDarwin) {
      expect(lstatSync(sidecarPath).isFile()).toBe(true);
      expect(modeOf(sidecarPath)).toBe(0o644);
    }
    const probe = Bun.spawnSync([process.execPath, binPath, '--version'], {
      stdout: 'pipe',
      stderr: 'pipe',
    });
    expect(probe.exitCode).toBe(0);
    expect(probe.stdout.toString().trim()).toBe('0.99.1');
    expect(leftovers(prefix)).toEqual([]);
    expect(readdirSync(scratch)).toEqual([]);
  });

  test('verifyInstalledFiles failure on an unchanged run fails without claiming rollback and never prints ready:', async () => {
    const prefix = join(s.work, 'unchanged-corrupt-prefix');
    const scratch = join(s.work, 'unchanged-corrupt-tmp');
    mkdirSync(scratch, { recursive: true });
    s.published = release('0.99.1');
    expect((await invokeInstallerDirect(s, { prefix })).exitCode).toBe(0);

    const binPath = join(prefix, 'bin/stitchwire');
    let removedAfterVersionCheck = false;
    const runner: ProcessRunner = async (argv, options) => {
      const result = await runProcess(argv, options);
      if (
        argv.some((arg) => arg.endsWith('/install/bin/stitchwire')) &&
        !removedAfterVersionCheck
      ) {
        removedAfterVersionCheck = true;
        unlinkSync(binPath);
      }
      return result;
    };

    const failed = await invokeInstallerDirect(s, {
      prefix,
      env: { TMPDIR: scratch },
      deps: { runner },
    });
    expect(failed.exitCode).toBe(1);
    expect(failed.stderr).toContain('missing or not a regular file');
    expect(failed.stderr).not.toContain('the previous installation was put back');
    expect(failed.stdout).not.toContain('ready:');
    expect(failed.stderr).not.toContain('ready:');
    expect(readdirSync(scratch)).toEqual([]);
  });

  test('rollback restores pre-existing symlinks (target-backed and dangling) and unreadable 0000 files; linkSync failure fails closed', async () => {
    for (const kind of ['regular-target', 'dangling-target'] as const) {
      const prefix = join(s.work, `symlink-rollback-${kind}`);
      const binPath = join(prefix, 'bin/stitchwire');
      s.published = release('0.99.1');
      expect((await invokeInstallerDirect(s, { prefix })).exitCode).toBe(0);

      const linkTarget =
        kind === 'regular-target'
          ? join(s.work, `symlink-real-target-${kind}`)
          : join(s.work, `symlink-missing-target-${kind}`);
      if (kind === 'regular-target') renameSync(binPath, linkTarget);
      else unlinkSync(binPath);
      symlinkSync(linkTarget, binPath);

      const stagedBinFds = new Set<number>();
      const fsOps: FsOps = {
        ...defaultFsOps,
        openSync(path, flags, mode) {
          const fd = defaultFsOps.openSync(path, flags, mode);
          if (String(path).includes('/bin/stitchwire.install.')) stagedBinFds.add(fd);
          return fd;
        },
        fchmodSync(fd, mode) {
          return defaultFsOps.fchmodSync(fd, stagedBinFds.has(fd) ? 0o644 : mode);
        },
        closeSync(fd) {
          stagedBinFds.delete(fd);
          return defaultFsOps.closeSync(fd);
        },
      };

      const failed = await invokeInstallerDirect(s, { prefix, deps: { fsOps } });
      expect({ kind, exitCode: failed.exitCode }).toEqual({ kind, exitCode: 1 });
      expect(failed.stderr).toContain('the previous installation was put back');
      expect(lstatSync(binPath).isSymbolicLink()).toBe(true);
      expect(readlinkSync(binPath)).toBe(linkTarget);
      expect(leftovers(prefix)).toEqual([]);
    }

    // Unreadable 0000 sidecar: backed up via linkSync and restored on rollback; if linkSync also fails, refuse before swap.
    if (isDarwin) {
      const prefix = join(s.work, 'unreadable-rollback-prefix');
      s.published = release('0.99.1');
      expect((await invokeInstallerDirect(s, { prefix })).exitCode).toBe(0);
      const sidecarPath = join(prefix, `native/darwin-${process.arch}.node`);
      chmodSync(sidecarPath, 0o000);
      try {
        // Case 1: linkSync fails -> fails closed BEFORE Phase 2 swap, leaving 0000 file untouched.
        const failLinkFs: FsOps = {
          ...defaultFsOps,
          linkSync() {
            throw Object.assign(new Error('operation not permitted'), { code: 'EPERM' });
          },
        };
        const refused = await invokeInstallerDirect(s, {
          prefix,
          deps: { fsOps: failLinkFs },
        });
        expect(refused.exitCode).toBe(1);
        expect(refused.stderr).toContain('cannot back up unreadable destination');
        expect(modeOf(sidecarPath)).toBe(0o000);
        expect(leftovers(prefix)).toEqual([]);

        // Case 2: linkSync succeeds, then post-swap mode verification fails -> rollback restores 0000 file!
        const stagedSidecarFds = new Set<number>();
        const corruptModeFs: FsOps = {
          ...defaultFsOps,
          openSync(path, flags, mode) {
            const fd = defaultFsOps.openSync(path, flags, mode);
            if (String(path).includes('.node.install.')) stagedSidecarFds.add(fd);
            return fd;
          },
          fchmodSync(fd, mode) {
            return defaultFsOps.fchmodSync(fd, stagedSidecarFds.has(fd) ? 0o600 : mode);
          },
          closeSync(fd) {
            stagedSidecarFds.delete(fd);
            return defaultFsOps.closeSync(fd);
          },
        };
        const rolledBack = await invokeInstallerDirect(s, {
          prefix,
          deps: { fsOps: corruptModeFs },
        });
        expect(rolledBack.exitCode).toBe(1);
        expect(rolledBack.stderr).toContain('the previous installation was put back');
        expect(modeOf(sidecarPath)).toBe(0o000);
        expect(leftovers(prefix)).toEqual([]);
      } finally {
        if (existsSync(sidecarPath)) chmodSync(sidecarPath, 0o644);
      }
    }
  });

  test('pinning --version 0.58.0 without SHA256SUMS.sig is refused fail-closed, nested JSON manifest parses, and --version timeout refuses before swap', async () => {
    const unsigned0580 = release('0.58.0');
    delete unsigned0580.files['/SHA256SUMS.sig'];
    s.published = unsigned0580;

    for (const pin of ['0.58.0', 'v0.58.0']) {
      const prefix = join(s.work, `unsigned-0580-${pin}`);
      const refused = await invokeInstallerDirect(s, {
        prefix,
        args: ['--version', pin],
      });
      expect({ pin, exitCode: refused.exitCode }).toEqual({ pin, exitCode: 3 });
      expect(refused.stderr).toContain('cannot fetch release checksum signature');
      expect(existsSync(prefix)).toBe(false);
    }

    const nestedPrefix = join(s.work, 'nested-manifest-prefix');
    s.published = resealed(release('0.99.4'), (text) => {
      const parsed = fieldsOf(JSON.parse(text));
      return JSON.stringify({
        metadata: { version: '9.9.9', build: { nested: true } },
        ...parsed,
        extra: { notes: ['ok'] },
      });
    });
    const ok = await invokeInstallerDirect(s, { prefix: nestedPrefix });
    expect({ exitCode: ok.exitCode, stderr: ok.stderr }).toEqual({
      exitCode: 0,
      stderr: '',
    });
    expect(s.installed(nestedPrefix).binary).toBe(s.published.binary);

    // Staged binary `--version` timeout leaves prior installation untouched.
    const timeoutPrefix = join(s.work, 'version-timeout-prefix');
    s.published = release('0.99.1');
    expect((await invokeInstallerDirect(s, { prefix: timeoutPrefix })).exitCode).toBe(0);
    const before = s.installed(timeoutPrefix);

    s.published = release('0.99.2');
    const runner: ProcessRunner = async (argv, options) => {
      if (
        argv.includes('--version') &&
        argv.some((arg) => arg.endsWith('/install/bin/stitchwire'))
      ) {
        return {
          exitCode: null,
          signalCode: 'SIGTERM',
          stdout: '',
          stderr: '',
          timedOut: true,
          aborted: false,
        };
      }
      return runProcess(argv, options);
    };
    const refused = await invokeInstallerDirect(s, {
      prefix: timeoutPrefix,
      deps: { runner },
    });
    expect(refused.exitCode).toBe(1);
    expect(refused.stderr).toContain(
      'timed out reporting --version; existing installation untouched',
    );
    expect(s.installed(timeoutPrefix)).toEqual(before);
    expect(leftovers(timeoutPrefix)).toEqual([]);
  });
});
