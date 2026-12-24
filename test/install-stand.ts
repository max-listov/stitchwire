import { createPublicKey } from 'node:crypto';
import {
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { generateSigningKey } from '../packages/runtime/src/fleet/signature.ts';
import {
  EMBEDDED_PUBLIC_KEY_ENV,
  type InstallDeps,
  runInstallerMain,
} from '../scripts/installer/main.ts';
import { releasePublicKey, signChecksums } from '../scripts/release-signature.ts';
import { macosAppArchive } from '../scripts/runtime-assets.ts';
import { releaseSetFiles } from './candidate-fixture.ts';

const INSTALL_SCRIPT = resolve(import.meta.dir, '..', 'contrib/install.sh');
const signer = generateSigningKey();
const signerPublicKey = signer.publicKey;
export const signerPublicKeyPem = createPublicKey({
  format: 'jwk',
  key: { kty: 'OKP', crv: 'Ed25519', x: signer.publicKey },
})
  .export({ type: 'spki', format: 'pem' })
  .toString();
export const isDarwin = process.platform === 'darwin';

export function modeOf(path: string): number {
  return lstatSync(path).mode & 0o7777;
}

/** Invokes `runInstallerMain` directly against an `InstallStand` with injectable deps/signals. */
export async function invokeInstallerDirect(
  stand: InstallStand,
  params: {
    prefix: string;
    args?: string[];
    env?: Record<string, string | undefined>;
    deps?: InstallDeps;
    signal?: AbortSignal;
    platform?: string;
    arch?: string;
  },
) {
  stand.requests.length = 0;
  let stdout = '';
  let stderr = '';
  const env: Record<string, string | undefined> = {
    PATH: process.env.PATH ?? '/usr/bin:/bin',
    HOME: stand.work,
    STITCHWIRE_RELEASE_BASE: `http://127.0.0.1:${stand.server.port}`,
    STITCHWIRE_PREFIX: params.prefix,
    [EMBEDDED_PUBLIC_KEY_ENV]: signerPublicKey,
    ...params.env,
  };
  const exitCode = await runInstallerMain(params.args ?? [], env, {
    platform: params.platform,
    arch: params.arch,
    signal: params.signal,
    attachProcessSignals: false,
    deps: params.deps,
    streams: {
      writeStdout(text) {
        stdout += text;
      },
      writeStderr(text) {
        stderr += text;
      },
    },
  });
  return { exitCode, stdout, stderr, envAfter: env };
}

/** Files the installer leaves beside what it installs: staged copies or kept previous files. */
export function leftovers(prefix: string): string[] {
  return ['bin', 'native']
    .map((dir) => join(prefix, dir))
    .filter((dir) => existsSync(dir))
    .flatMap((dir) => readdirSync(dir).filter((name) => /\.(install|prev)\./.test(name)));
}

export function soleEntry(entries: string[], label: string): string {
  if (entries.length !== 1 || entries[0] === undefined) {
    throw new Error(
      `expected exactly one ${label}, got ${entries.length}: ${entries.join(', ')}`,
    );
  }
  return entries[0];
}

/** The archive of the service's app as a release carries it; the installer leaves its signature to the runtime. */
export function appArchive(
  work: string,
  version: string,
  name = 'StitchWire Service.app',
) {
  const staged = mkdtempSync(join(work, 'app-'));
  mkdirSync(join(staged, name, 'Contents'), { recursive: true });
  writeFileSync(join(staged, name, 'Contents/Info.plist'), version);
  const packed = Bun.spawnSync(['tar', '-czf', '-', '-C', staged, name], {
    env: { ...process.env, COPYFILE_DISABLE: '1' },
  });
  if (packed.exitCode !== 0) throw new Error(`tar failed: ${packed.stderr.toString()}`);
  return { [macosAppArchive(version)]: packed.stdout };
}

/** What `stitchwire status --brief --json` prints for a node with these broker releases; null is silent. */
export function briefOf(params: {
  brokers: readonly (string | null)[];
  daemons?: readonly {
    role: 'node' | 'broker';
    running: boolean;
    version: string | null;
    connected: boolean | null;
  }[];
}): string {
  const known = params.brokers
    .filter((version) => version !== null)
    .sort(Bun.semver.order);
  const silent = known.length < params.brokers.length;
  return JSON.stringify({
    tool: 'stitchwire',
    update: {
      maxVersion: silent ? '99.0.0' : (known[0] ?? '99.0.0'),
      reason: 'the brokers say so',
    },
    daemons: params.daemons ?? [
      { role: 'node', running: false, version: null, connected: null },
    ],
    brokers: params.brokers.map((version, index) => ({ lane: `lane-${index}`, version })),
  });
}

export type Tamper = 'binary' | 'sidecar' | 'manifest' | null;
export type Release = {
  version: string;
  binary: string;
  native: string;
  /** Served path (`/name`) to bytes. */
  files: Record<string, Buffer>;
};

/**
 * One release as the server publishes it: the release set create-candidate seals, with a runtime that
 * answers `--version` (with `reports`, when it should lie), repeats `brief.json` of its configuration
 * directory for `status --brief`, and a synthetic native module. Asked about the macOS service it
 * answers from `service.json` there, without one as a machine where nothing is left to do, and writes
 * every such call to `service-calls`.
 */
export function release(
  version: string,
  tamper: Tamper = null,
  reports = version,
): Release {
  const binary = `#!/usr/bin/env bun
if (Bun.argv.includes('--version')) console.log('${reports}');
if (Bun.argv.includes('--brief')) {
  const brief = Bun.file(process.env.STITCHWIRE_CONFIG_DIR + '/brief.json');
  if (await brief.exists()) console.log(await brief.text());
  else process.exitCode = 1;
}
if (process.argv[2] === 'service') {
  const { appendFileSync, existsSync } = require('node:fs');
  const [verb, ...rest] = process.argv.slice(3);
  const dir = process.env.STITCHWIRE_CONFIG_DIR;
  const file = Bun.file(dir + '/service.json');
  const said = (await file.exists()) ? await file.json() : {};
  const app = rest.includes('--app') ? rest[rest.indexOf('--app') + 1] : null;
  const call = { by: '${version}', verb, rest: rest.filter((arg) => arg !== app), app: app !== null && existsSync(app + '/Contents') };
  if (existsSync(dir)) appendFileSync(dir + '/service-calls', JSON.stringify(call) + '\\n');
  if (verb === 'install' && said.signalParent) {
    // As the real command: interrupted together with the installer, it still finishes what it began.
    process.on('SIGTERM', () => {});
    process.kill(process.ppid, 'SIGTERM');
    process.kill(process.pid, 'SIGTERM');
    await Bun.sleep(300);
    appendFileSync(dir + '/service-calls', JSON.stringify({ finished: true }) + '\\n');
  }
  const settled = { app: { version: '${version}', registered: true }, service: null, configured: false, obstacle: null };
  const answer = { status: settled, install: { state: 'running' }, uninstall: { removed: true }, ...said }[verb];
  if (answer.fails) {
    console.error(answer.fails);
    process.exitCode = 1;
  } else console.log(JSON.stringify(answer));
}
`;
  const native = `synthetic-darwin-native-sidecar-bytes-${version}`;
  const set = releaseSetFiles(version, (role) =>
    role === 'candidate'
      ? binary
      : role === 'candidate-native'
        ? native
        : `synthetic ${role}\n`,
  );
  const files: Record<string, Buffer> = {};
  for (const [name, bytes] of set) files[`/${name}`] = bytes;
  const sums = files['/SHA256SUMS'];
  if (!sums) throw new Error('the fixture lacks SHA256SUMS');
  files['/SHA256SUMS.sig'] = signChecksums(sums, signer.privateKeyPem);
  const tampered = (name: string, change: (text: string) => string) => {
    files[`/${name}`] = Buffer.from(change(String(files[`/${name}`])));
  };
  const candidate = `stitchwire-${version}`;
  if (tamper === 'binary') tampered(candidate, (text) => `${text}// tampered\n`);
  if (tamper === 'sidecar')
    tampered(`${candidate}.darwin-${process.arch}.node`, (text) => `${text}-tampered`);
  if (tamper === 'manifest')
    tampered('manifest.json', (text) => text.replace(version, `${version}-tampered`));
  return { version, binary, native, files };
}

/**
 * Re-seal a release's manifest after `change` rewrites it (as JSON text), so SHA256SUMS lists it
 * again; `extra` lines are appended to SHA256SUMS. This is a release whose origin wrote it this way.
 */
export function resealed(
  base: Release,
  change: (manifest: string) => string,
  extra: Record<string, string | Buffer> = {},
): Release {
  const manifest = Buffer.from(change(String(base.files['/manifest.json'])));
  const sums = String(base.files['/SHA256SUMS'])
    .split('\n')
    .filter((line) => line !== '' && !line.endsWith('  manifest.json'));
  const files: Record<string, Buffer> = { ...base.files, '/manifest.json': manifest };
  for (const [name, content] of Object.entries(extra)) {
    const bytes = typeof content === 'string' ? Buffer.from(content) : content;
    sums.push(`${sha256(bytes)}  ${name}`);
    // Served where an HTTP client normalises the name to, so a downloader that trusts it gets the bytes.
    files[new URL(name, 'http://release/').pathname] = bytes;
  }
  sums.push(`${sha256(manifest)}  manifest.json`, '');
  files['/SHA256SUMS'] = Buffer.from(sums.join('\n'));
  files['/SHA256SUMS.sig'] = signChecksums(files['/SHA256SUMS'], signer.privateKeyPem);
  return { ...base, files };
}

/** A scratch home inside `*.noindex` and a loopback http server that publishes `published`, recording each request path. */
export function installStand() {
  const root = mkdtempSync(join(tmpdir(), 'stitchwire-install-sh-'));
  const work = join(root, 'work.noindex');
  mkdirSync(work);
  const installer = join(work, 'install.sh');
  const installerScript = readFileSync(INSTALL_SCRIPT, 'utf8').replace(
    releasePublicKey(),
    signer.publicKey,
  );
  writeFileSync(installer, installerScript, { mode: 0o755 });
  const requests: string[] = [];
  let published = release('0.99.1');
  const server = Bun.serve({
    port: 0,
    hostname: '127.0.0.1',
    fetch(req): Response {
      const path = new URL(req.url).pathname;
      requests.push(path);
      const body = published.files[path];
      return body === undefined
        ? new Response('not found', { status: 404 })
        : new Response(body);
    },
  });
  const baseEnv = (prefix: string, env: Record<string, string>) => ({
    PATH: process.env.PATH ?? '/usr/bin:/bin',
    HOME: work,
    STITCHWIRE_RELEASE_BASE: `http://127.0.0.1:${stand.server.port}`,
    STITCHWIRE_PREFIX: prefix,
    STITCHWIRE_BUN: process.execPath,
    ...env,
  });
  const stand = {
    root,
    work,
    installerPath: installer,
    installerScript,
    requests,
    server,
    get published(): Release {
      return published;
    },
    set published(value: Release) {
      published = value;
    },
    /** The macOS user's `curl … | bash` runs the system bash, so the script runs under /bin/bash. */
    async run(prefix: string, env: Record<string, string> = {}, args: string[] = []) {
      requests.length = 0;
      const child = Bun.spawn(['/bin/bash', installer, ...args], {
        env: baseEnv(prefix, env),
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const [exitCode, stdout, stderr] = await Promise.all([
        child.exited,
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
      ]);
      return { exitCode, stdout, stderr };
    },
    /** Exercises the real `curl … | /bin/bash -s -- ...` stdin pipe path (including truncated streams). */
    async runPiped(
      prefix: string,
      env: Record<string, string> = {},
      args: string[] = [],
      scriptBody = installerScript,
    ) {
      requests.length = 0;
      const child = Bun.spawn(['/bin/bash', '-s', '--', ...args], {
        env: baseEnv(prefix, env),
        stdin: 'pipe',
        stdout: 'pipe',
        stderr: 'pipe',
      });
      child.stdin.write(scriptBody);
      child.stdin.end();
      const [exitCode, stdout, stderr] = await Promise.all([
        child.exited,
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
      ]);
      return { exitCode, stdout, stderr };
    },
    installed(prefix: string) {
      const read = (path: string) =>
        existsSync(path) ? readFileSync(path, 'utf8') : null;
      return {
        binary: read(join(prefix, 'bin/stitchwire')),
        sidecar: isDarwin
          ? read(join(prefix, `native/darwin-${process.arch}.node`))
          : null,
      };
    },
    /** A PATH holding only the named tools, so a missing one is really missing. */
    toolsOnly(name: string, tools: string[]) {
      const dir = join(work, name);
      mkdirSync(dir);
      for (const tool of tools) {
        const found = Bun.which(tool);
        if (found === null) throw new Error(`test needs ${tool} on PATH`);
        symlinkSync(found, join(dir, tool));
      }
      return dir;
    },
    /** A directory with one executable script named `name`, to put first on PATH. */
    shim(dir: string, name: string, script: string) {
      const path = join(work, dir);
      mkdirSync(path, { recursive: true });
      writeFileSync(join(path, name), script, { mode: 0o755 });
      return path;
    },
    close() {
      stand.server.stop(true);
      rmSync(root, { recursive: true, force: true });
    },
  };
  return stand;
}
export type InstallStand = ReturnType<typeof installStand>;
