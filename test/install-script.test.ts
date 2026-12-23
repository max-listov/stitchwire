import { afterAll, describe, expect, test } from 'bun:test';
import { createPublicKey } from 'node:crypto';
import {
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import { generateSigningKey } from '../packages/runtime/src/fleet/signature.ts';
import {
  briefOf,
  type InstallStand,
  installStand,
  isDarwin,
  leftovers,
  release,
  resealed,
  signerPublicKeyPem,
} from './install-stand.ts';

describe('contrib/install.sh standalone installer', () => {
  const s: InstallStand = installStand();
  afterAll(() => s.close());

  test('installs verified binary and macOS native sidecar and is idempotent on repeat', async () => {
    s.published = release('0.99.1');
    const prefix = join(s.work, 'prefix');
    mkdirSync(prefix, { recursive: true });

    const first = await s.run(prefix);
    expect(first.exitCode).toBe(0);
    expect(first.stdout).toContain('ready: stitchwire 0.99.1');
    expect(s.installed(prefix)).toEqual({
      binary: s.published.binary,
      sidecar: isDarwin ? s.published.native : null,
    });
    expect(statSync(join(prefix, 'bin/stitchwire')).mode & 0o111).toBeGreaterThan(0);

    const second = await s.run(prefix);
    expect(second.exitCode).toBe(0);
    expect(second.stdout).toContain('unchanged');
    expect(s.requests).toEqual(['/manifest.json', '/SHA256SUMS', '/SHA256SUMS.sig']);
  });

  test('piped stdin execution (`curl | bash`) forwards CLI flags and installs cleanly, while truncated streams run nothing', async () => {
    s.published = release('0.99.1');
    const prefix = join(s.work, 'piped-prefix');

    const piped = await s.runPiped(prefix, {}, ['--json']);
    expect(piped.exitCode).toBe(0);
    expect(JSON.parse(piped.stdout.trim())).toMatchObject({
      tool: 'stitchwire',
      action: 'installed',
      toVersion: '0.99.1',
    });
    expect(s.installed(prefix).binary).toBe(s.published.binary);

    // Help flag through stdin pipe reaches Bun verbatim past `--`.
    const help = await s.runPiped(join(s.work, 'piped-help'), {}, ['-h']);
    expect(help.exitCode).toBe(0);
    expect(help.stdout).toContain('Usage: install.sh');
    expect(s.requests).toEqual([]);

    // Truncated stream cut mid-heredoc fails syntax check and never makes a request or touches disk.
    const truncatedPrefix = join(s.work, 'truncated-prefix');
    const cutPoint = Math.floor(s.installerScript.length * 0.5);
    const truncated = await s.runPiped(
      truncatedPrefix,
      {},
      [],
      s.installerScript.slice(0, cutPoint),
    );
    expect(truncated.exitCode).not.toBe(0);
    expect(s.requests).toEqual([]);
    expect(existsSync(truncatedPrefix)).toBe(false);
  });

  test('without Bun the only line on stderr is the reason', async () => {
    const refused = await s.run(join(s.work, 'no-bun-prefix'), {
      PATH: '',
      STITCHWIRE_BUN: '',
    });
    expect(refused).toEqual({
      exitCode: 1,
      stdout: '',
      stderr: 'bun not found: install it first (https://bun.sh) or set STITCHWIRE_BUN\n',
    });
    expect(s.requests).toEqual([]);
  });

  test('runs with an empty PATH when STITCHWIRE_BUN is set, and installs exact modes under umask 0077', async () => {
    s.published = release('0.99.1');
    const emptyPathPrefix = join(s.work, 'empty-path-prefix');
    const emptyPath = await s.run(emptyPathPrefix, { PATH: '' });
    expect({ exitCode: emptyPath.exitCode, stderr: emptyPath.stderr }).toEqual({
      exitCode: 0,
      stderr: '',
    });
    expect(s.installed(emptyPathPrefix)).toEqual({
      binary: s.published.binary,
      sidecar: isDarwin ? s.published.native : null,
    });

    // Restrictive umask 0077 must not strip 0755 / 0644 permissions on staged or installed files.
    const umaskPrefix = join(s.work, 'umask-0077-prefix');
    const child = Bun.spawn(
      ['/bin/bash', '-c', 'umask 0077 && exec /bin/bash "$1"', '_', s.installerPath],
      {
        env: {
          PATH: '',
          HOME: s.work,
          STITCHWIRE_RELEASE_BASE: `http://127.0.0.1:${s.server.port}`,
          STITCHWIRE_PREFIX: umaskPrefix,
          STITCHWIRE_BUN: process.execPath,
        },
        stdout: 'pipe',
        stderr: 'pipe',
      },
    );
    const [exitCode, , stderr] = await Promise.all([
      child.exited,
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);
    expect({ exitCode, stderr }).toEqual({ exitCode: 0, stderr: '' });
    expect(lstatSync(join(umaskPrefix, 'bin/stitchwire')).mode & 0o7777).toBe(0o755);
    if (isDarwin) {
      expect(
        lstatSync(join(umaskPrefix, `native/darwin-${process.arch}.node`)).mode & 0o7777,
      ).toBe(0o644);
    }
  });

  test('a manifest written on one line is read the same: the candidate, not the client', async () => {
    const prefix = join(s.work, 'minified-prefix');
    s.published = resealed(release('0.99.4'), (text) => JSON.stringify(JSON.parse(text)));
    expect(String(s.published.files['/manifest.json'])).not.toContain('\n');
    const result = await s.run(prefix);
    expect({ exitCode: result.exitCode, stderr: result.stderr }).toEqual({
      exitCode: 0,
      stderr: '',
    });
    expect(s.installed(prefix).binary).toBe(s.published.binary);
    expect(s.requests).not.toContain('/stitchwire-client-0.99.4.tgz');
  });

  test('a candidate file that is a path, or another file of the release, is refused before any download', async () => {
    const prefix = join(s.work, 'names-prefix');
    const scratch = join(s.work, 'tmp');
    mkdirSync(scratch);
    for (const file of [
      '../escaped-file',
      'sub/escaped-file',
      'stitchwire-client-0.99.5.tgz',
    ]) {
      s.published = resealed(
        release('0.99.5'),
        (text) => text.replace('"name": "stitchwire-0.99.5"', `"name": "${file}"`),
        file.includes('escaped')
          ? { [file]: 'planted', [`${file}.darwin-${process.arch}.node`]: 'planted' }
          : {},
      );
      const refused = await s.run(prefix, { TMPDIR: scratch });
      expect({ file, exitCode: refused.exitCode }).toEqual({ file, exitCode: 3 });
      expect(refused.stderr).toContain(
        'manifest.json does not list the runtime stitchwire-0.99.5',
      );
      expect(s.requests).toEqual(['/manifest.json', '/SHA256SUMS', '/SHA256SUMS.sig']);
      expect(readdirSync(scratch)).toEqual([]);
      expect(existsSync(prefix)).toBe(false);
    }
    s.published = resealed(release('0.99.5'), (text) =>
      text.replace('"version": "0.99.5"', '"version": "0.99.5-x"'),
    );
    const malformed = await s.run(prefix);
    expect(malformed.stderr).toContain('version of the form X.Y.Z');
  });

  test('a pinned --version refuses a release of another version before any download', async () => {
    const prefix = join(s.work, 'pinned-prefix');
    s.published = release('0.99.6');
    const refused = await s.run(prefix, {}, ['--version', 'v0.99.7']);
    expect({ exitCode: refused.exitCode, stderr: refused.stderr.trim() }).toEqual({
      exitCode: 3,
      stderr: 'the release names version 0.99.6, not the requested 0.99.7',
    });
    expect(s.requests).toEqual(['/manifest.json', '/SHA256SUMS', '/SHA256SUMS.sig']);
    expect(existsSync(prefix)).toBe(false);
    for (const pin of ['0.99.6', 'v0.99.6']) {
      const pinned = await s.run(join(s.work, `pinned-${pin}`), {}, ['--version', pin]);
      expect({ pin, exitCode: pinned.exitCode }).toEqual({ pin, exitCode: 0 });
    }
  });

  test('a tampered update fails closed and leaves an existing installation byte for byte as it was', async () => {
    const prefix = join(s.work, 'existing');
    s.published = release('0.99.1');
    expect((await s.run(prefix)).exitCode).toBe(0);
    const before = s.installed(prefix);

    for (const tamper of isDarwin
      ? (['binary', 'sidecar'] as const)
      : (['binary'] as const)) {
      s.published = release('0.99.2', tamper);
      const failed = await s.run(prefix);
      expect({ tamper, exitCode: failed.exitCode }).toEqual({ tamper, exitCode: 3 });
      expect(failed.stderr).toContain('checksum mismatch');
      expect(failed.stderr).toContain('existing installation untouched');
      expect(s.installed(prefix)).toEqual(before);
    }

    s.published = release('0.99.2');
    expect((await s.run(prefix)).exitCode).toBe(0);
    expect(s.installed(prefix).binary).toBe(s.published.binary);
  });

  test('a binary that reports another version is refused from its staged copy; installed files are untouched', async () => {
    const prefix = join(s.work, 'version-prefix');
    s.published = release('0.99.1');
    expect((await s.run(prefix)).exitCode).toBe(0);
    const before = s.installed(prefix);
    s.published = release('0.99.6', null, '0.99.7');
    const refused = await s.run(prefix);
    expect(refused.exitCode).toBe(1);
    expect(refused.stderr).toContain(
      "the downloaded binary reported '0.99.7', expected '0.99.6'",
    );
    expect(s.installed(prefix)).toEqual(before);
    expect(leftovers(prefix)).toEqual([]);

    const fresh = join(s.work, 'version-fresh');
    expect((await s.run(fresh)).exitCode).toBe(1);
    expect(s.installed(fresh)).toEqual({ binary: null, sidecar: null });
  });

  test('a manifest that does not match SHA256SUMS is refused before any file is fetched', async () => {
    const prefix = join(s.work, 'manifest-prefix');
    s.published = release('0.99.1');
    expect((await s.run(prefix)).exitCode).toBe(0);
    const before = s.installed(prefix);
    s.published = release('0.99.3', 'manifest');
    const failed = await s.run(prefix);
    expect(failed.exitCode).toBe(3);
    expect(failed.stderr).toContain('manifest.json checksum mismatch');
    expect(s.requests).toEqual(['/manifest.json', '/SHA256SUMS', '/SHA256SUMS.sig']);
    expect(s.installed(prefix)).toEqual(before);
  });

  test('a replaced signature or checksum list stops an upgrade before fetching executable bytes', async () => {
    const prefix = join(s.work, 'signature-prefix');
    s.published = release('0.99.1');
    expect((await s.run(prefix)).exitCode).toBe(0);
    const before = s.installed(prefix);
    for (const file of ['/SHA256SUMS', '/SHA256SUMS.sig']) {
      s.published = release('0.99.2');
      const original = s.published.files[file];
      if (!original) throw new Error(`missing fixture: ${file}`);
      s.published.files[file] = Buffer.concat([original, Buffer.from('changed')]);
      const refused = await s.run(prefix);
      expect(refused.exitCode).toBe(3);
      expect(refused.stderr).toContain('invalid release checksum signature');
      expect(s.requests).toEqual(['/manifest.json', '/SHA256SUMS', '/SHA256SUMS.sig']);
      expect(s.installed(prefix)).toEqual(before);
    }
  });

  test('without Bun (or with a directory in STITCHWIRE_BUN) the installer refuses and never installs Bun', async () => {
    const prefix = join(s.work, 'no-bun-prefix');
    const failed = await s.run(prefix, { PATH: '', STITCHWIRE_BUN: '' });
    expect(failed.exitCode).toBe(1);
    expect(failed.stderr).toContain('bun not found: install it first (https://bun.sh)');
    expect(s.requests).toEqual([]);
    expect(existsSync(join(s.work, '.bun'))).toBe(false);

    const dirBun = join(s.work, 'bun-is-a-dir');
    mkdirSync(dirBun);
    const refusedDir = await s.run(prefix, { PATH: '', STITCHWIRE_BUN: dirBun });
    expect(refusedDir.exitCode).toBe(1);
    expect(refusedDir.stderr).toContain(
      `bun executable not found or not executable: ${dirBun}`,
    );
    expect(s.requests).toEqual([]);
  });

  test('--json emits structured summary on stdout across fresh install, idempotent repeat, upgrade and configured state', async () => {
    const prefix = join(s.work, 'json-prefix');
    const configDir = join(s.work, 'json-config');
    s.published = release('0.99.1');
    const first = await s.run(prefix, { STITCHWIRE_CONFIG_DIR: configDir }, ['--json']);
    expect(first.exitCode).toBe(0);
    expect(JSON.parse(first.stdout.trim())).toEqual({
      tool: 'stitchwire',
      action: 'installed',
      fromVersion: null,
      toVersion: '0.99.1',
      changed: true,
      path: join(prefix, 'bin/stitchwire'),
      configured: false,
      restarted: [],
      warnings: [
        `add ${join(prefix, 'bin')} to your PATH to invoke \`stitchwire\` directly`,
      ],
    });
    expect(first.stderr).toContain('ready: stitchwire 0.99.1');

    mkdirSync(configDir, { recursive: true });
    writeFileSync(join(configDir, 'node.json'), '{}');
    const repeat = await s.run(
      prefix,
      {
        STITCHWIRE_CONFIG_DIR: configDir,
        PATH: `${join(prefix, 'bin')}:${process.env.PATH ?? '/usr/bin:/bin'}`,
      },
      ['--json'],
    );
    expect(repeat.exitCode).toBe(0);
    expect(JSON.parse(repeat.stdout.trim())).toEqual({
      tool: 'stitchwire',
      action: 'noop',
      fromVersion: '0.99.1',
      toVersion: '0.99.1',
      changed: false,
      path: join(prefix, 'bin/stitchwire'),
      configured: true,
      restarted: [],
      warnings: [],
    });

    writeFileSync(join(configDir, 'brief.json'), briefOf({ brokers: ['0.99.2'] }));
    s.published = release('0.99.2');
    const upgraded = await s.run(
      prefix,
      {
        STITCHWIRE_CONFIG_DIR: configDir,
        PATH: `${join(prefix, 'bin')}:${process.env.PATH ?? '/usr/bin:/bin'}`,
      },
      ['--json'],
    );
    expect(upgraded.exitCode).toBe(0);
    expect(JSON.parse(upgraded.stdout.trim())).toMatchObject({
      tool: 'stitchwire',
      action: 'updated',
      fromVersion: '0.99.1',
      toVersion: '0.99.2',
      configured: true,
      warnings: [],
    });
  });

  test('--pubkey verifies against an external SPKI PEM Ed25519 key and fails closed on mismatch or missing file', async () => {
    const prefix = join(s.work, 'pubkey-prefix');
    const goodPem = join(s.work, 'good.pub.pem');
    const wrongPem = join(s.work, 'wrong.pub.pem');
    const badPem = join(s.work, 'bad.pub.pem');
    writeFileSync(goodPem, signerPublicKeyPem);
    const other = generateSigningKey();
    writeFileSync(
      wrongPem,
      createPublicKey({
        format: 'jwk',
        key: { kty: 'OKP', crv: 'Ed25519', x: other.publicKey },
      })
        .export({ type: 'spki', format: 'pem' })
        .toString(),
    );
    writeFileSync(badPem, 'not a pem key\n');
    s.published = release('0.99.1');

    const missing = await s.run(prefix, {}, ['--pubkey', join(s.work, 'absent.pem')]);
    expect(missing.exitCode).toBe(1);
    expect(missing.stderr).toContain('public key file not found');

    const wrong = await s.run(prefix, {}, ['--pubkey', wrongPem]);
    expect(wrong.exitCode).toBe(3);
    expect(wrong.stderr).toContain('invalid release checksum signature');

    const malformed = await s.run(prefix, {}, ['--pubkey', badPem]);
    expect(malformed.exitCode).toBe(1);
    expect(malformed.stderr).toContain('invalid release checksum signature');

    const unknown = await s.run(prefix, {}, ['--bogus-flag']);
    expect(unknown.exitCode).toBe(1);
    expect(unknown.stderr).toContain('unknown option: --bogus-flag');

    const ok = await s.run(prefix, {}, ['--pubkey', goodPem, '--json']);
    expect(ok.exitCode).toBe(0);
    expect(JSON.parse(ok.stdout.trim())).toMatchObject({
      action: 'installed',
      toVersion: '0.99.1',
    });
  });
});
