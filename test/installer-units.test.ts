import { describe, expect, test } from 'bun:test';
import { generateKeyPairSync, sign } from 'node:crypto';
import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readlinkSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  buildJsonSummary,
  parseCliArgs,
  parseVersionOption,
  resolveEnvironment,
  validateRepo,
} from '../scripts/installer/cli.ts';
import {
  backupExistingDestination,
  defaultFsOps,
  type FsOps,
  writeExclusiveCopy,
} from '../scripts/installer/install.ts';
import { EMBEDDED_PUBLIC_KEY_ENV, runInstallerMain } from '../scripts/installer/main.ts';
import { runProcess } from '../scripts/installer/process.ts';
import {
  fetchBytes,
  fetchToFile,
  isLoopbackHost,
  loadCustomCa,
  validateReleaseBase,
} from '../scripts/installer/transport.ts';
import {
  loadExternalPublicKey,
  parseSha256Sums,
  sha256Hex,
  validateEmbeddedPublicKey,
  verifyAndParseManifest,
  verifySumsSignature,
} from '../scripts/installer/verify.ts';

describe('installer unit controls (cli, verify, transport, process, install, macos-app)', () => {
  test('parseCliArgs and resolveEnvironment enforce flags, OS/arch, repo, and version validation', () => {
    expect(parseCliArgs([])).toEqual({
      jsonMode: false,
      version: null,
      fromFolder: null,
      pubkeyFile: null,
      help: false,
    });
    expect(
      parseCliArgs(['--json', '--version', 'v1.2.3', '--pubkey', '/tmp/a.pem']),
    ).toEqual({
      jsonMode: true,
      version: '1.2.3',
      fromFolder: null,
      pubkeyFile: '/tmp/a.pem',
      help: false,
    });
    expect(
      parseCliArgs(['--pubkey=/tmp/b.pem', '--from=/tmp/set', '--no-install-bun', '-h']),
    ).toEqual({
      jsonMode: false,
      version: null,
      fromFolder: '/tmp/set',
      pubkeyFile: '/tmp/b.pem',
      help: true,
    });

    expect(() => parseCliArgs(['--pubkey'])).toThrow('--pubkey requires a path');
    expect(() => parseCliArgs(['--pubkey', ''])).toThrow('--pubkey requires a path');
    expect(() => parseCliArgs(['--pubkey='])).toThrow('--pubkey requires a path');
    expect(() => parseCliArgs(['--from'])).toThrow('--from requires a path');
    expect(() => parseCliArgs(['--version='])).toThrow(
      '--version requires a release version',
    );
    expect(() => parseCliArgs(['--version', '1.2.3', '--version=1.2.4'])).toThrow(
      '--version is given twice',
    );
    expect(() => parseCliArgs(['--json=1'])).toThrow('unknown option: --json=1');
    expect(() => parseCliArgs(['--'])).toThrow('unknown option: --');
    expect(() => parseCliArgs(['--nope'])).toThrow('unknown option: --nope');
    // The macOS service is no choice any more: a caller that still asks for it is told so.
    expect(() => parseCliArgs(['--with-macos-app'])).toThrow(
      'unknown option: --with-macos-app',
    );

    expect(validateRepo('owner-1/repo_2.js')).toBe('owner-1/repo_2.js');
    for (const badRepo of [
      'noslash',
      '../evil',
      'a/b/c',
      './repo',
      'owner/..',
      'a b/c',
    ]) {
      expect(() => validateRepo(badRepo)).toThrow('STITCHWIRE_REPO');
    }

    expect(parseVersionOption('1.2.3')).toBe('1.2.3');
    expect(parseVersionOption('v1.2.3')).toBe('1.2.3');
    for (const badVer of ['1.2', 'v1.2.3-rc1', '../1.2.3', 'latest']) {
      expect(() => parseVersionOption(badVer)).toThrow('--version must be of the form');
    }

    expect(() => resolveEnvironment({ HOME: '/tmp/home' }, 'win32', 'x64')).toThrow(
      'unsupported OS',
    );
    expect(() => resolveEnvironment({ HOME: '/tmp/home' }, 'linux', 'ia32')).toThrow(
      'unsupported architecture',
    );
    expect(() => resolveEnvironment({}, 'linux', 'x64')).toThrow(
      'STITCHWIRE_PREFIX or HOME',
    );

    expect(
      buildJsonSummary({
        previousVersion: '',
        version: '1.0.0',
        changed: true,
        binPath: '/tmp/bin/stitchwire',
        configured: false,
        restarted: [],
        warnings: ['add to PATH'],
      }),
    ).toEqual({
      tool: 'stitchwire',
      action: 'installed',
      fromVersion: null,
      toVersion: '1.0.0',
      changed: true,
      path: '/tmp/bin/stitchwire',
      configured: false,
      restarted: [],
      warnings: ['add to PATH'],
    });
  });

  test('verify enforces Ed25519 SPKI-only public keys, rejects private/RSA keys, and validates sums and manifest strictly', () => {
    const work = mkdtempSync(join(tmpdir(), 'stitchwire-verify-unit-'));
    try {
      const ed = generateKeyPairSync('ed25519');
      const rsa = generateKeyPairSync('rsa', { modulusLength: 2048 });

      const edPubPath = join(work, 'ed.pub.pem');
      const edPrivPath = join(work, 'ed.priv.pem');
      const rsaPubPath = join(work, 'rsa.pub.pem');

      writeFileSync(
        edPubPath,
        ed.publicKey.export({ type: 'spki', format: 'pem' }).toString(),
      );
      writeFileSync(
        edPrivPath,
        ed.privateKey.export({ type: 'pkcs8', format: 'pem' }).toString(),
      );
      writeFileSync(
        rsaPubPath,
        rsa.publicKey.export({ type: 'spki', format: 'pem' }).toString(),
      );

      const loadedEd = loadExternalPublicKey(edPubPath);
      expect(loadedEd.asymmetricKeyType).toBe('ed25519');
      expect(() => loadExternalPublicKey(edPrivPath)).toThrow(
        'invalid release checksum signature',
      );
      expect(() => loadExternalPublicKey(rsaPubPath)).toThrow(
        'invalid release checksum signature',
      );
      expect(() => validateEmbeddedPublicKey('short')).toThrow(
        'embedded release public key',
      );

      const sumsBytes = new TextEncoder().encode(`${'a'.repeat(64)}  manifest.json\n`);
      const goodSig = sign(null, sumsBytes, ed.privateKey);
      expect(() => verifySumsSignature(sumsBytes, goodSig, loadedEd)).not.toThrow();
      // While the key is replaced the file holds two signatures; the pinned key verifies either place.
      const otherSig = sign(null, sumsBytes, generateKeyPairSync('ed25519').privateKey);
      for (const pair of [
        [goodSig, otherSig],
        [otherSig, goodSig],
      ])
        expect(() =>
          verifySumsSignature(sumsBytes, Buffer.concat(pair), loadedEd),
        ).not.toThrow();
      const unverified = [
        new Uint8Array(),
        goodSig.subarray(0, 63),
        otherSig,
        Buffer.concat([otherSig, otherSig]),
        Buffer.concat([goodSig, otherSig.subarray(0, 36)]),
        Buffer.concat([goodSig, otherSig, otherSig]),
      ];
      for (const bytes of unverified)
        expect(() => verifySumsSignature(sumsBytes, bytes, loadedEd)).toThrow(
          'invalid release checksum signature',
        );

      expect(() => parseSha256Sums(new Uint8Array([0xff, 0xfe]))).toThrow(
        'not valid UTF-8',
      );
      expect(() =>
        parseSha256Sums(new TextEncoder().encode('not-a-valid-line\n')),
      ).toThrow('malformed line');
      expect(() =>
        parseSha256Sums(
          new TextEncoder().encode(
            `${'a'.repeat(64)}  file.bin\n${'b'.repeat(64)}  file.bin\n`,
          ),
        ),
      ).toThrow('duplicate entry');
      const tabSums = parseSha256Sums(
        new TextEncoder().encode(`${'c'.repeat(64)}\tfile.bin\n`),
      );
      expect(tabSums.get('file.bin')).toBe('c'.repeat(64));

      const manifestBytes = new TextEncoder().encode(
        JSON.stringify({
          schema: 'stitch-release/1',
          tool: 'stitchwire',
          version: '1.2.3',
          requires: [
            { tool: 'bun', version: '1.4.4', note: 'a field this reader does not know' },
          ],
          assets: [{ name: 'stitchwire-1.2.3', kind: 'candidate', nested: { ok: true } }],
          own: { ok: true },
        }),
      );
      const manifestSums = new Map([['manifest.json', sha256Hex(manifestBytes)]]);
      expect(verifyAndParseManifest(manifestBytes, manifestSums, '1.2.3')).toEqual({
        version: '1.2.3',
        candidateFile: 'stitchwire-1.2.3',
        minBunVersion: '1.4.4',
      });
      expect(() =>
        verifyAndParseManifest(
          new Uint8Array([0xff]),
          new Map([['manifest.json', sha256Hex(new Uint8Array([0xff]))]]),
          null,
        ),
      ).toThrow('not valid UTF-8');
      const badJson = new TextEncoder().encode('{bad');
      expect(() =>
        verifyAndParseManifest(
          badJson,
          new Map([['manifest.json', sha256Hex(badJson)]]),
          null,
        ),
      ).toThrow('not valid JSON');
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  });

  test('transport enforces trailing ?/# refusal, X.509 CA validation, stalled-body timeout, byte caps, and stream cancellation', async () => {
    expect(isLoopbackHost('localhost')).toBe(true);
    expect(isLoopbackHost('[::1]')).toBe(true);
    expect(isLoopbackHost('127.0.0.1')).toBe(true);
    expect(isLoopbackHost('127.255.255.254')).toBe(true);
    expect(isLoopbackHost('localhost.')).toBe(false);
    expect(isLoopbackHost('foo.localhost')).toBe(false);
    expect(isLoopbackHost('[::ffff:7f00:1]')).toBe(false);
    expect(isLoopbackHost('127.0.0.256')).toBe(false);
    expect(validateReleaseBase('https://example.invalid/releases/')).toBe(
      'https://example.invalid/releases',
    );
    expect(() => validateReleaseBase('https://example.invalid/releases?')).toThrow(
      'query string or fragment',
    );
    expect(() => validateReleaseBase('https://example.invalid/releases#')).toThrow(
      'query string or fragment',
    );

    const work = mkdtempSync(join(tmpdir(), 'stitchwire-transport-unit-'));
    const server = Bun.serve({
      port: 0,
      hostname: '127.0.0.1',
      fetch(req) {
        const path = new URL(req.url).pathname;
        if (path === '/stall') {
          return new Response(
            new ReadableStream({
              start(controller) {
                controller.enqueue(new TextEncoder().encode('partial'));
              },
            }),
          );
        }
        if (path === '/big') return new Response('x'.repeat(2048));
        if (path === '/redir-creds') {
          return new Response(null, {
            status: 302,
            headers: { location: 'https://user:pass@127.0.0.1/file' },
          });
        }
        if (path === '/redir-no-loc') return new Response(null, { status: 302 });
        return new Response('ok');
      },
    });
    try {
      // CA validation rejects directory, FIFO, truncated PEM, and invalid X.509 certificate bytes.
      const dirCa = join(work, 'ca-dir');
      mkdirSync(dirCa);
      expect(() => loadCustomCa(dirCa)).toThrow('not a regular file');
      const badPem = join(work, 'bad-x509.pem');
      writeFileSync(
        badPem,
        '-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n',
      );
      expect(() => loadCustomCa(badPem)).toThrow('invalid X.509 certificate');
      const unclosedPem = join(work, 'unclosed.pem');
      writeFileSync(unclosedPem, '-----BEGIN CERTIFICATE-----\ngarbage\n');
      expect(() => loadCustomCa(unclosedPem)).toThrow('valid PEM certificate');
      const mkfifoPath = Bun.which('mkfifo');
      if (mkfifoPath !== null) {
        const fifoCa = join(work, 'ca.fifo');
        expect(
          Bun.spawnSync([mkfifoPath, fifoCa], { stdout: 'pipe', stderr: 'pipe' })
            .exitCode,
        ).toBe(0);
        expect(() => loadCustomCa(fifoCa)).toThrow('not a regular file');
      }

      const base = `http://127.0.0.1:${server.port}`;
      await expect(
        fetchBytes(`${base}/stall`, { metadataTimeoutMs: 150 }),
      ).rejects.toThrow('cannot fetch');
      await expect(fetchBytes(`${base}/big`, { maxMetadataBytes: 512 })).rejects.toThrow(
        'maximum size',
      );

      const dlDir = join(work, 'dl');
      mkdirSync(dlDir);
      const partialDest = join(dlDir, 'partial.bin');
      await expect(
        fetchToFile(`${base}/big`, partialDest, { maxArtifactBytes: 512 }),
      ).rejects.toThrow('maximum size');
      expect(defaultFsOps.readdirSync(dlDir)).toEqual([]);

      await expect(fetchBytes(`${base}/redir-creds`)).rejects.toThrow(
        'must not carry credentials',
      );
      await expect(fetchBytes(`${base}/redir-no-loc`)).rejects.toThrow(
        'missing Location header',
      );

      // Verify response streams are ALWAYS cancelled on Content-Length overflow and openSync EEXIST failure.
      let cancelCount = 0;
      const makeFakeFetch = (headers: Record<string, string>) => async () =>
        new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(new TextEncoder().encode('hello'));
            },
            cancel() {
              cancelCount += 1;
            },
          }),
          { status: 200, headers },
        );

      await expect(
        fetchBytes('https://example.invalid/huge', {
          fetchImpl: makeFakeFetch({ 'content-length': '9999999' }),
          maxMetadataBytes: 100,
        }),
      ).rejects.toThrow('maximum size');
      expect(cancelCount).toBe(1);

      const existing = join(dlDir, 'already-exists.bin');
      writeFileSync(existing, 'keep-me');
      await expect(
        fetchToFile('https://example.invalid/file', existing, {
          fetchImpl: makeFakeFetch({}),
        }),
      ).rejects.toThrow('cannot store');
      expect(cancelCount).toBe(2);
      expect(readFileSync(existing, 'utf8')).toBe('keep-me');
    } finally {
      server.stop(true);
      rmSync(work, { recursive: true, force: true });
    }
  });

  test('writeExclusiveCopy preserves existing files/symlinks on EEXIST/ELOOP and backupExistingDestination handles EACCES fail-closed', () => {
    const work = mkdtempSync(join(tmpdir(), 'stitchwire-install-unit-'));
    try {
      const src = join(work, 'src.bin');
      writeFileSync(src, 'new-content');

      // Pre-existing regular file must remain intact when O_EXCL fails with EEXIST.
      const existingFile = join(work, 'existing.bin');
      writeFileSync(existingFile, 'preserve-regular-file');
      expect(() => writeExclusiveCopy(src, existingFile, 0o755, defaultFsOps)).toThrow();
      expect(readFileSync(existingFile, 'utf8')).toBe('preserve-regular-file');

      // Pre-existing symlink (including dangling) must remain intact when O_EXCL|O_NOFOLLOW fails.
      const existingLink = join(work, 'existing.link');
      symlinkSync(join(work, 'missing-target'), existingLink);
      expect(() => writeExclusiveCopy(src, existingLink, 0o755, defaultFsOps)).toThrow();
      expect(lstatSync(existingLink).isSymbolicLink()).toBe(true);
      expect(readlinkSync(existingLink)).toBe(join(work, 'missing-target'));

      // Unreadable 0000 file: backup succeeds via linkSync, and fails closed if linkSync throws EPERM.
      const unreadable = join(work, 'secret.node');
      writeFileSync(unreadable, 'original-bytes');
      chmodSync(unreadable, 0o000);
      try {
        const hardlinkPrev = join(work, 'secret.node.prev.1');
        expect(backupExistingDestination(unreadable, hardlinkPrev, defaultFsOps)).toBe(
          true,
        );
        expect(lstatSync(hardlinkPrev).ino).toBe(lstatSync(unreadable).ino);

        const failLinkFs: FsOps = {
          ...defaultFsOps,
          linkSync() {
            throw Object.assign(new Error('not permitted'), { code: 'EPERM' });
          },
        };
        expect(() =>
          backupExistingDestination(
            unreadable,
            join(work, 'secret.node.prev.2'),
            failLinkFs,
          ),
        ).toThrow('cannot back up unreadable destination');
      } finally {
        chmodSync(unreadable, 0o644);
      }
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  });

  test('runProcess enforces timeout, readiness-gated abort termination, and output capping', async () => {
    const work = mkdtempSync(join(tmpdir(), 'stitchwire-proc-unit-'));
    try {
      const timed = await runProcess(
        [process.execPath, '-e', 'await Bun.sleep(10000);'],
        {
          timeoutMs: 150,
        },
      );
      expect(timed.timedOut).toBe(true);

      // Wait on a real child-readiness sentinel file (bounded ceiling, no fixed sleep) before aborting.
      const readyFile = join(work, 'child-ready');
      const controller = new AbortController();
      const pending = runProcess(
        [
          process.execPath,
          '-e',
          `require("node:fs").writeFileSync(${JSON.stringify(readyFile)}, "ready"); await Bun.sleep(10000);`,
        ],
        { timeoutMs: 10_000, signal: controller.signal },
      );
      const deadline = Date.now() + 5_000;
      while (!existsSync(readyFile)) {
        if (Date.now() > deadline)
          throw new Error('timed out waiting for child readiness sentinel');
        await Bun.sleep(10);
      }
      controller.abort(new Error('SIGTERM'));
      const aborted = await pending;
      expect(aborted.aborted).toBe(true);

      const capped = await runProcess(
        [process.execPath, '-e', 'process.stdout.write("A".repeat(4096));'],
        {
          timeoutMs: 5_000,
          maxOutputBytes: 128,
        },
      );
      expect(capped.exitCode).toBe(0);
      expect(capped.stdout.length).toBe(128);
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  });

  test('the embedded release key never stays in the environment', async () => {
    const env: Record<string, string | undefined> = {
      [EMBEDDED_PUBLIC_KEY_ENV]: 'A'.repeat(43),
    };
    let out = '';
    const code = await runInstallerMain(['--help'], env, {
      attachProcessSignals: false,
      streams: {
        writeStdout(text) {
          out += text;
        },
        writeStderr() {},
      },
    });
    expect(code).toBe(0);
    expect(out).toContain('Usage: install.sh');
    expect(EMBEDDED_PUBLIC_KEY_ENV in env).toBe(false);
  });
});
