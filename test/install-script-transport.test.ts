import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { type InstallStand, installStand } from './install-stand.ts';

/**
 * The installer downloads over https, takes plain http only from this machine, and follows no redirect
 * off https. A loopback https server with its own certificate stands in for a release origin; Bun
 * trusts that certificate through `CURL_CA_BUNDLE`, `SSL_CERT_FILE`, or `NODE_EXTRA_CA_CERTS`.
 */
describe('contrib/install.sh transport', () => {
  const s: InstallStand = installStand();
  let tls: ReturnType<typeof Bun.serve> | null = null;
  let ipv6Server: ReturnType<typeof Bun.serve> | null = null;
  let redirectServer: ReturnType<typeof Bun.serve> | null = null;
  let caBundle = '';

  beforeAll(() => {
    const key = join(s.work, 'key.pem');
    caBundle = join(s.work, 'cert.pem');
    writeFileSync(
      join(s.work, 'cert.cnf'),
      '[req]\ndistinguished_name=dn\nprompt=no\n[dn]\nCN=127.0.0.1\n',
    );
    const made = Bun.spawnSync(
      [
        'openssl',
        'req',
        '-x509',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-keyout',
        key,
        '-out',
        caBundle,
        '-days',
        '1',
        '-config',
        join(s.work, 'cert.cnf'),
        '-addext',
        'subjectAltName=IP:127.0.0.1',
      ],
      { stdout: 'pipe', stderr: 'pipe' },
    );
    if (made.exitCode !== 0) throw new Error(`openssl req: ${made.stderr.toString()}`);

    tls = Bun.serve({
      port: 0,
      hostname: '127.0.0.1',
      tls: { cert: Bun.file(caBundle), key: Bun.file(key) },
      fetch(req) {
        const parsed = new URL(req.url);
        const path = parsed.pathname;
        // `/to-http/<file>` redirects to the plain loopback server.
        if (path.startsWith('/to-http/')) {
          return Response.redirect(
            `http://127.0.0.1:${s.server.port}/${path.slice('/to-http/'.length)}`,
            302,
          );
        }
        // `/to-file/<file>` redirects to a file:// URI.
        if (path.startsWith('/to-file/')) {
          return new Response(null, {
            status: 302,
            headers: { location: 'file:///etc/passwd' },
          });
        }
        // `/rel/<file>` performs a relative https redirect including a signed query string.
        if (path.startsWith('/rel/')) {
          return new Response(null, {
            status: 302,
            headers: {
              location: `/signed/${path.slice('/rel/'.length)}?sig=synthetic-token`,
            },
          });
        }
        if (path.startsWith('/signed/')) {
          const target = `/${path.slice('/signed/'.length)}`;
          const body = s.published.files[target];
          return body === undefined
            ? new Response('not found', { status: 404 })
            : new Response(body);
        }
        // `/loop/<file>` redirects indefinitely to exercise the MAX_REDIRECTS ceiling.
        if (path.startsWith('/loop/')) {
          return new Response(null, { status: 302, headers: { location: path } });
        }
        const body = s.published.files[path];
        return body === undefined
          ? new Response('not found', { status: 404 })
          : new Response(body);
      },
    });

    // Plain loopback server that redirects to another plain loopback HTTP URL (`http -> http` refusal).
    redirectServer = Bun.serve({
      port: 0,
      hostname: '127.0.0.1',
      fetch(req) {
        const path = new URL(req.url).pathname;
        return Response.redirect(`http://127.0.0.1:${s.server.port}${path}`, 302);
      },
    });

    try {
      ipv6Server = Bun.serve({
        port: 0,
        hostname: '::1',
        fetch(req) {
          const path = new URL(req.url).pathname;
          const body = s.published.files[path];
          return body === undefined
            ? new Response('not found', { status: 404 })
            : new Response(body);
        },
      });
    } catch {
      ipv6Server = null;
    }
  });

  afterAll(() => {
    tls?.stop(true);
    redirectServer?.stop(true);
    ipv6Server?.stop(true);
    s.close();
  });

  test('plain http outside loopback, credentials on http/https, and queries/fragments on base URL are refused before any request', async () => {
    for (const base of [
      'http://example.invalid',
      'http://127.0.0.1.example.invalid',
      'http://localhost.example.invalid',
      'http://localhost.',
      'http://sub.localhost',
      'http://127.0.0.256',
      'http://[::ffff:7f00:1]',
      'ftp://127.0.0.1',
      'file:///tmp/release',
    ]) {
      const prefix = join(s.work, 'refused');
      const refused = await s.run(prefix, { STITCHWIRE_RELEASE_BASE: base });
      expect({ base, exitCode: refused.exitCode }).toEqual({ base, exitCode: 1 });
      expect(refused.stderr).toMatch(
        /plain http:\/\/ is refused outside loopback|must be an https:\/\/ URL/,
      );
      expect(existsSync(prefix)).toBe(false);
    }

    for (const credBase of [
      `http://user@127.0.0.1:${s.server.port}`,
      `https://user@127.0.0.1:${tls?.port}`,
      `https://user:pass@127.0.0.1:${tls?.port}`,
    ]) {
      const credentials = await s.run(join(s.work, 'refused-creds'), {
        STITCHWIRE_RELEASE_BASE: credBase,
      });
      expect({ credBase, exitCode: credentials.exitCode }).toEqual({
        credBase,
        exitCode: 1,
      });
      expect(credentials.stderr).toContain('must not carry credentials');
      expect(s.requests).toEqual([]);
    }

    for (const extraBase of [
      `https://127.0.0.1:${tls?.port}?foo=bar`,
      `https://127.0.0.1:${tls?.port}#frag`,
      `https://127.0.0.1:${tls?.port}/path?`,
      `https://127.0.0.1:${tls?.port}/path#`,
    ]) {
      const refused = await s.run(join(s.work, 'refused-query'), {
        STITCHWIRE_RELEASE_BASE: extraBase,
      });
      expect({ extraBase, exitCode: refused.exitCode }).toEqual({
        extraBase,
        exitCode: 1,
      });
      expect(refused.stderr).toContain('query string or fragment');
    }
  });

  test('https installs with CURL_CA_BUNDLE, SSL_CERT_FILE, and NODE_EXTRA_CA_CERTS; invalid CURL_CA_BUNDLE fails closed; plain http works on loopback', async () => {
    for (const caVar of [
      'CURL_CA_BUNDLE',
      'SSL_CERT_FILE',
      'NODE_EXTRA_CA_CERTS',
    ] as const) {
      const overTls = await s.run(join(s.work, `tls-${caVar}`), {
        STITCHWIRE_RELEASE_BASE: `https://127.0.0.1:${tls?.port}`,
        [caVar]: caBundle,
      });
      expect({ caVar, exitCode: overTls.exitCode, stderr: overTls.stderr }).toEqual({
        caVar,
        exitCode: 0,
        stderr: '',
      });
    }

    // Negative controls: missing, non-PEM, truncated/garbage PEM, extra unclosed header, and directory.
    const badCaFile = join(s.work, 'not-a-cert.pem');
    writeFileSync(badCaFile, 'not a certificate\n');
    const garbageCaFile = join(s.work, 'garbage-cert.pem');
    writeFileSync(
      garbageCaFile,
      '-----BEGIN CERTIFICATE-----\ngarbage\n-----END CERTIFICATE-----\n',
    );
    const truncatedCaFile = join(s.work, 'truncated-cert.pem');
    writeFileSync(
      truncatedCaFile,
      `${readFileSync(caBundle, 'utf8')}\n-----BEGIN CERTIFICATE-----\ngarbage\n`,
    );
    const dirCaPath = join(s.work, 'ca-is-dir');
    mkdirSync(dirCaPath);
    for (const badPath of [
      join(s.work, 'missing-ca.pem'),
      badCaFile,
      garbageCaFile,
      truncatedCaFile,
      dirCaPath,
    ]) {
      const refused = await s.run(join(s.work, 'bad-ca-prefix'), {
        STITCHWIRE_RELEASE_BASE: `https://127.0.0.1:${tls?.port}`,
        CURL_CA_BUNDLE: badPath,
      });
      expect({ badPath, exitCode: refused.exitCode }).toEqual({ badPath, exitCode: 1 });
      expect(refused.stderr).toContain('CURL_CA_BUNDLE');
    }

    for (const host of ['127.0.0.1', 'localhost']) {
      const local = await s.run(join(s.work, `${host}-prefix`), {
        STITCHWIRE_RELEASE_BASE: `http://${host}:${s.server.port}`,
      });
      expect({ host, exitCode: local.exitCode }).toEqual({ host, exitCode: 0 });
    }

    if (ipv6Server !== null) {
      const ipv6 = await s.run(join(s.work, 'ipv6-loopback-prefix'), {
        STITCHWIRE_RELEASE_BASE: `http://[::1]:${ipv6Server.port}`,
      });
      expect({ exitCode: ipv6.exitCode, stderr: ipv6.stderr }).toEqual({
        exitCode: 0,
        stderr: '',
      });
    }
  });

  test('redirects enforce https-only, allow relative https targets with query strings, and enforce the hop limit', async () => {
    // 1. https -> http refused; plain server never contacted.
    const httpsToHttp = await s.run(join(s.work, 'redir-https-http'), {
      STITCHWIRE_RELEASE_BASE: `https://127.0.0.1:${tls?.port}/to-http`,
      CURL_CA_BUNDLE: caBundle,
    });
    expect(httpsToHttp.exitCode).toBe(3);
    expect(httpsToHttp.stderr).toContain('cannot fetch');
    expect(httpsToHttp.stderr).toMatch(/redirect to protocol "http" is not supported/i);
    expect(s.requests).toEqual([]);
    expect(existsSync(join(s.work, 'redir-https-http'))).toBe(false);

    // 2. http -> http refused (parity with curl --proto-redir '=https').
    const httpToHttp = await s.run(join(s.work, 'redir-http-http'), {
      STITCHWIRE_RELEASE_BASE: `http://127.0.0.1:${redirectServer?.port}`,
    });
    expect(httpToHttp.exitCode).toBe(3);
    expect(httpToHttp.stderr).toContain('cannot fetch');
    expect(httpToHttp.stderr).toContain('not supported');
    expect(s.requests).toEqual([]);

    // 3. https -> file: refused.
    const httpsToFile = await s.run(join(s.work, 'redir-https-file'), {
      STITCHWIRE_RELEASE_BASE: `https://127.0.0.1:${tls?.port}/to-file`,
      CURL_CA_BUNDLE: caBundle,
    });
    expect(httpsToFile.exitCode).toBe(3);
    expect(httpsToFile.stderr).toContain('cannot fetch');
    expect(httpsToFile.stderr).toContain('not supported');

    // 4. Relative https -> https redirect with signed query string succeeds.
    const relHttps = await s.run(join(s.work, 'redir-rel-https'), {
      STITCHWIRE_RELEASE_BASE: `https://127.0.0.1:${tls?.port}/rel`,
      CURL_CA_BUNDLE: caBundle,
    });
    expect({ exitCode: relHttps.exitCode, stderr: relHttps.stderr }).toEqual({
      exitCode: 0,
      stderr: '',
    });

    // 5. Redirect loop hits hop limit and fails cleanly.
    const loop = await s.run(join(s.work, 'redir-loop'), {
      STITCHWIRE_RELEASE_BASE: `https://127.0.0.1:${tls?.port}/loop`,
      CURL_CA_BUNDLE: caBundle,
    });
    expect(loop.exitCode).toBe(3);
    expect(loop.stderr).toContain('too many redirects');
  });
});
