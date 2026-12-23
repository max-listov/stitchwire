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
  statSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import {
  type InstallStand,
  installStand,
  isDarwin,
  leftovers,
  modeOf,
  release,
} from './install-stand.ts';

function runBinaryVersion(binPath: string) {
  return Bun.spawnSync([binPath, '--version'], {
    env: { PATH: `${dirname(process.execPath)}:${process.env.PATH ?? '/usr/bin:/bin'}` },
    stdout: 'pipe',
    stderr: 'pipe',
  });
}

describe('contrib/install.sh file type, mode, and destination slot verification', () => {
  const s: InstallStand = installStand();
  afterAll(() => s.close());

  test('refuses directories and symlinks-to-directories at destination slots before downloading artifacts', async () => {
    s.published = release('0.99.1');
    const slots = isDarwin
      ? [
          { label: 'bin', rel: 'bin/stitchwire' },
          { label: 'native', rel: `native/darwin-${process.arch}.node` },
        ]
      : [{ label: 'bin', rel: 'bin/stitchwire' }];

    for (const slot of slots) {
      for (const kind of ['dir', 'symlink-to-dir'] as const) {
        const prefix = join(s.work, `slot-${slot.label}-${kind}`);
        const dest = join(prefix, slot.rel);
        mkdirSync(dirname(dest), { recursive: true });

        const realDir =
          kind === 'dir' ? dest : join(s.work, `real-dir-${slot.label}-${kind}`);
        mkdirSync(realDir, { recursive: true });
        writeFileSync(join(realDir, 'sentinel.txt'), 'sentinel-keep');
        if (kind === 'symlink-to-dir') {
          symlinkSync(realDir, dest);
        }

        const refused = await s.run(prefix);
        expect({ slot: slot.label, kind, exitCode: refused.exitCode }).toEqual({
          slot: slot.label,
          kind,
          exitCode: 1,
        });
        expect(refused.stderr).toContain('directory');
        expect(refused.stdout).not.toContain('ready:');
        expect(refused.stderr).not.toContain('ready:');
        expect(s.requests).toEqual(['/manifest.json', '/SHA256SUMS', '/SHA256SUMS.sig']);

        if (kind === 'dir') {
          expect(lstatSync(dest).isDirectory()).toBe(true);
        } else {
          expect(lstatSync(dest).isSymbolicLink()).toBe(true);
          expect(readlinkSync(dest)).toBe(realDir);
        }
        expect(readdirSync(realDir)).toEqual(['sentinel.txt']);
        expect(readFileSync(join(realDir, 'sentinel.txt'), 'utf8')).toBe('sentinel-keep');
        expect(leftovers(prefix)).toEqual([]);
      }
    }

    // Non-directory parent (regular file at prefix/bin) is also refused before any artifact download.
    const fileParentPrefix = join(s.work, 'slot-file-parent');
    mkdirSync(fileParentPrefix, { recursive: true });
    const binFile = join(fileParentPrefix, 'bin');
    writeFileSync(binFile, 'not-a-directory');
    const fileParentRefused = await s.run(fileParentPrefix);
    expect(fileParentRefused.exitCode).toBe(1);
    expect(fileParentRefused.stderr).toContain('not a directory');
    expect(fileParentRefused.stdout).not.toContain('ready:');
    expect(fileParentRefused.stderr).not.toContain('ready:');
    expect(s.requests).toEqual(['/manifest.json', '/SHA256SUMS', '/SHA256SUMS.sig']);
    expect(readFileSync(binFile, 'utf8')).toBe('not-a-directory');

    // Deep non-directory ancestor (regular file above prefix) and dangling symlink parent are refused too.
    const deepFile = join(s.work, 'deep-non-dir');
    writeFileSync(deepFile, 'stop');
    const deepRefused = await s.run(join(deepFile, 'nested/prefix'));
    expect(deepRefused.exitCode).toBe(1);
    expect(deepRefused.stderr).toContain('not a directory');

    const danglingPrefix = join(s.work, 'slot-dangling-parent');
    mkdirSync(danglingPrefix, { recursive: true });
    symlinkSync(join(s.work, 'no-such-dir'), join(danglingPrefix, 'bin'));
    const danglingRefused = await s.run(danglingPrefix);
    expect(danglingRefused.exitCode).toBe(1);
    expect(danglingRefused.stderr).toContain('not a directory');

    // Non-regular destination file (FIFO) is refused without blocking or downloading artifacts.
    const mkfifoPath = Bun.which('mkfifo');
    if (mkfifoPath !== null) {
      const fifoPrefix = join(s.work, 'slot-fifo');
      const fifoDest = join(fifoPrefix, 'bin/stitchwire');
      mkdirSync(dirname(fifoDest), { recursive: true });
      const created = Bun.spawnSync([mkfifoPath, fifoDest], {
        stdout: 'pipe',
        stderr: 'pipe',
      });
      expect(created.exitCode).toBe(0);
      const fifoRefused = await s.run(fifoPrefix);
      expect(fifoRefused.exitCode).toBe(1);
      expect(fifoRefused.stderr).toContain('not a regular file');
      expect(fifoRefused.stdout).not.toContain('ready:');
      expect(fifoRefused.stderr).not.toContain('ready:');
      expect(s.requests).toEqual(['/manifest.json', '/SHA256SUMS', '/SHA256SUMS.sig']);
      expect(lstatSync(fifoDest).isFIFO()).toBe(true);
    }
  });

  test('repairs wrong permissions on binary (0644) and macOS sidecar (0600, 0000) and becomes idempotent on repeat', async () => {
    const prefix = join(s.work, 'mode-repair-prefix');
    s.published = release('0.99.1');
    const initial = await s.run(prefix);
    expect(initial.exitCode).toBe(0);

    const binPath = join(prefix, 'bin/stitchwire');
    const sidecarPath = join(prefix, `native/darwin-${process.arch}.node`);
    expect(modeOf(binPath)).toBe(0o755);
    if (isDarwin) expect(modeOf(sidecarPath)).toBe(0o644);

    // Strip execute permission on bin/stitchwire while keeping identical bytes.
    chmodSync(binPath, 0o644);
    expect(modeOf(binPath)).toBe(0o644);

    const repairedBin = await s.run(prefix, {}, ['--json']);
    expect({ exitCode: repairedBin.exitCode, stderr: repairedBin.stderr }).toMatchObject({
      exitCode: 0,
    });
    expect(JSON.parse(repairedBin.stdout.trim())).toMatchObject({
      action: 'noop',
      changed: true,
      toVersion: '0.99.1',
    });
    expect(lstatSync(binPath).isFile()).toBe(true);
    expect(modeOf(binPath)).toBe(0o755);
    expect(leftovers(prefix)).toEqual([]);

    const versionCheck = runBinaryVersion(binPath);
    expect(versionCheck.exitCode).toBe(0);
    expect(versionCheck.stdout.toString().trim()).toBe('0.99.1');

    const repeatAfterBin = await s.run(prefix, {}, ['--json']);
    expect(repeatAfterBin.exitCode).toBe(0);
    expect(JSON.parse(repeatAfterBin.stdout.trim())).toMatchObject({
      action: 'noop',
      toVersion: '0.99.1',
    });
    expect(s.requests).toEqual(['/manifest.json', '/SHA256SUMS', '/SHA256SUMS.sig']);

    // On macOS, also test wrong modes (0600 and unreadable 0000) on the native sidecar.
    if (isDarwin) {
      for (const badMode of [0o600, 0o000]) {
        chmodSync(sidecarPath, badMode);
        expect(modeOf(sidecarPath)).toBe(badMode);

        try {
          const repairedSidecar = await s.run(prefix, {}, ['--json']);
          expect({
            badMode: badMode.toString(8),
            exitCode: repairedSidecar.exitCode,
            stderr: repairedSidecar.stderr,
          }).toMatchObject({ badMode: badMode.toString(8), exitCode: 0 });
          expect(JSON.parse(repairedSidecar.stdout.trim())).toMatchObject({
            action: 'noop',
            changed: true,
            toVersion: '0.99.1',
          });
          expect(lstatSync(sidecarPath).isFile()).toBe(true);
          expect(modeOf(sidecarPath)).toBe(0o644);
          expect(readFileSync(sidecarPath, 'utf8')).toBe(s.published.native);
          expect(leftovers(prefix)).toEqual([]);

          const repeatAfterSidecar = await s.run(prefix, {}, ['--json']);
          expect(repeatAfterSidecar.exitCode).toBe(0);
          expect(JSON.parse(repeatAfterSidecar.stdout.trim())).toMatchObject({
            action: 'noop',
            toVersion: '0.99.1',
          });
          expect(s.requests).toEqual([
            '/manifest.json',
            '/SHA256SUMS',
            '/SHA256SUMS.sig',
          ]);
        } finally {
          if (existsSync(sidecarPath) && modeOf(sidecarPath) === 0) {
            chmodSync(sidecarPath, 0o644);
          }
        }
      }
    }
  });

  test('replaces a symlink pointing to a matching 0755 file at bin/stitchwire with a regular 0755 file', async () => {
    const prefix = join(s.work, 'symlink-replace-prefix');
    s.published = release('0.99.1');
    expect((await s.run(prefix)).exitCode).toBe(0);

    const binPath = join(prefix, 'bin/stitchwire');
    const externalTarget = join(s.work, 'symlink-target-stitchwire');
    renameSync(binPath, externalTarget);
    expect(modeOf(externalTarget)).toBe(0o755);
    symlinkSync(externalTarget, binPath);
    expect(lstatSync(binPath).isSymbolicLink()).toBe(true);
    expect(statSync(binPath).isFile()).toBe(true);

    const replaced = await s.run(prefix, {}, ['--json']);
    expect({ exitCode: replaced.exitCode, stderr: replaced.stderr }).toMatchObject({
      exitCode: 0,
    });
    expect(JSON.parse(replaced.stdout.trim())).toMatchObject({
      action: 'installed',
      toVersion: '0.99.1',
    });
    expect(lstatSync(binPath).isSymbolicLink()).toBe(false);
    expect(lstatSync(binPath).isFile()).toBe(true);
    expect(modeOf(binPath)).toBe(0o755);
    expect(readFileSync(binPath, 'utf8')).toBe(s.published.binary);
    expect(readFileSync(externalTarget, 'utf8')).toBe(s.published.binary);
    expect(leftovers(prefix)).toEqual([]);

    const versionCheck = runBinaryVersion(binPath);
    expect(versionCheck.exitCode).toBe(0);
    expect(versionCheck.stdout.toString().trim()).toBe('0.99.1');

    const repeat = await s.run(prefix, {}, ['--json']);
    expect(repeat.exitCode).toBe(0);
    expect(JSON.parse(repeat.stdout.trim())).toMatchObject({
      action: 'noop',
      toVersion: '0.99.1',
    });
    expect(s.requests).toEqual(['/manifest.json', '/SHA256SUMS', '/SHA256SUMS.sig']);
  });
});
