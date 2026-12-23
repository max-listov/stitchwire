import { join } from 'node:path';

export const DEFAULT_REPO = 'max-listov/stitchwire';
const REPO_PATTERN = /^[A-Za-z0-9._-]+\/[A-Za-z0-9._-]+$/;
const VERSION_PIN_PATTERN = /^v?[0-9]+\.[0-9]+\.[0-9]+$/;
export const SEMVER_PATTERN = /^[0-9]+\.[0-9]+\.[0-9]+$/;

export const USAGE_TEXT = `Usage: install.sh [--version <X.Y.Z>] [--from <folder>] [--pubkey <spki-pem-file>] [--json]
                  [--with-macos-app] [--no-install-bun] [--help]

Options:
  --version <X.Y.Z>  Install exactly this release (default: the latest one)
  --from <folder>    Take the release files from a local folder instead of the network
  --pubkey <file>    Verify SHA256SUMS.sig with an external Ed25519 SPKI PEM public key file
  --json             Emit one JSON summary line on stdout (progress goes to stderr)
  --with-macos-app   On macOS, install signed StitchWire.app into $STITCHWIRE_APP_DIR
  --no-install-bun   Accepted for callers that install several tools; this installer never installs Bun
  -h, --help         Show this help text

Exit codes: 0 done, 1 error, 2 refused by a rule, 3 the release did not arrive or did not verify
`;

export class InstallerError extends Error {
  readonly exitCode: number;

  constructor(message: string, options?: { exitCode?: number; cause?: unknown }) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'InstallerError';
    this.exitCode = options?.exitCode ?? 1;
  }
}

/** A rule of this product says no: a downgrade, a second installer, a version above the brokers, an unsupported machine. */
export class RefusalError extends InstallerError {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, { ...options, exitCode: 2 });
    this.name = 'RefusalError';
  }
}

/** The release set did not arrive, or its signature, checksums or manifest do not hold. */
export class ReleaseSetError extends InstallerError {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, { ...options, exitCode: 3 });
    this.name = 'ReleaseSetError';
  }
}

export class InstallerAbortError extends Error {
  constructor(message = 'installation interrupted', options?: { cause?: unknown }) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'InstallerAbortError';
  }
}

export type CliOptions = {
  jsonMode: boolean;
  version: string | null;
  fromFolder: string | null;
  pubkeyFile: string | null;
  withMacosApp: boolean;
  help: boolean;
};

export type SupportedPlatform = 'darwin' | 'linux';
export type SupportedArch = 'arm64' | 'x64';

export type ResolvedEnv = {
  platform: SupportedPlatform;
  arch: SupportedArch;
  home: string;
  repo: string;
  releaseBase: string | null;
  prefix: string;
  binDir: string;
  nativeDir: string;
  appDir: string;
  configDir: string;
  curlCaBundle: string | null;
  skipLaunchServices: boolean;
  pathEnv: string;
};

export type OutputStreams = {
  writeStdout: (text: string) => void;
  writeStderr: (text: string) => void;
};

export type InstallerLogger = {
  say: (message: string) => void;
  stdoutLine: (line: string) => void;
};

export function createLogger(jsonMode: boolean, streams: OutputStreams): InstallerLogger {
  return {
    say(message: string): void {
      const line = `stitchwire-install: ${message}\n`;
      if (jsonMode) {
        streams.writeStderr(line);
      } else {
        streams.writeStdout(line);
      }
    },
    stdoutLine(line: string): void {
      streams.writeStdout(`${line}\n`);
    },
  };
}

/** Options that take a value, written `--name value` or `--name=value`. */
const VALUE_OPTIONS = new Map([
  ['--version', 'a release version of the form X.Y.Z'],
  ['--from', 'a path to a folder with the release files'],
  ['--pubkey', 'a path to an Ed25519 SPKI PEM public key file'],
]);

export function parseCliArgs(argv: readonly string[]): CliOptions {
  const flags = new Set<string>();
  const values = new Map<string, string>();
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i] ?? '';
    const equals = arg.indexOf('=');
    const name = equals < 0 ? arg : arg.slice(0, equals);
    const wanted = VALUE_OPTIONS.get(name);
    if (wanted !== undefined) {
      const value = equals < 0 ? argv[++i] : arg.slice(equals + 1);
      if (value === undefined || value === '')
        throw new InstallerError(`${name} requires ${wanted}`);
      if (values.has(name)) throw new InstallerError(`${name} is given twice`);
      values.set(name, value);
    } else if (
      ['--json', '--with-macos-app', '--no-install-bun', '-h', '--help'].includes(arg)
    ) {
      flags.add(arg);
    } else {
      throw new InstallerError(`unknown option: ${arg}`);
    }
  }
  const version = values.get('--version');
  return {
    jsonMode: flags.has('--json'),
    version: version === undefined ? null : parseVersionOption(version),
    fromFolder: values.get('--from') ?? null,
    pubkeyFile: values.get('--pubkey') ?? null,
    withMacosApp: flags.has('--with-macos-app'),
    help: flags.has('-h') || flags.has('--help'),
  };
}

export function validateRepo(repo: string): string {
  if (!REPO_PATTERN.test(repo)) {
    throw new InstallerError(
      `STITCHWIRE_REPO must be of the form owner/repo (got '${repo}')`,
    );
  }
  const [owner, name] = repo.split('/');
  if (owner === '.' || owner === '..' || name === '.' || name === '..') {
    throw new InstallerError(
      `STITCHWIRE_REPO must be of the form owner/repo (got '${repo}')`,
    );
  }
  return repo;
}

/** `X.Y.Z`; the leading `v` of a release tag is accepted and dropped. */
export function parseVersionOption(raw: string): string {
  if (!VERSION_PIN_PATTERN.test(raw)) {
    throw new InstallerError(
      `--version must be of the form X.Y.Z or vX.Y.Z (got '${raw}')`,
    );
  }
  return raw.replace(/^v/, '');
}

/** Orders two `X.Y.Z` versions; null when either is not one, so no caller reads "unknown" as "equal". */
export function compareVersions(left: string, right: string): number | null {
  if (!SEMVER_PATTERN.test(left) || !SEMVER_PATTERN.test(right)) return null;
  const a = left.split('.').map(Number);
  const b = right.split('.').map(Number);
  for (let index = 0; index < 3; index += 1) {
    const difference = (a[index] ?? 0) - (b[index] ?? 0);
    if (difference !== 0) return Math.sign(difference);
  }
  return 0;
}

export function parseSkipLaunchServices(raw: string | undefined): boolean {
  if (raw === undefined || raw === '' || raw === '0') return false;
  if (raw === '1') return true;
  throw new InstallerError(
    `STITCHWIRE_SKIP_LAUNCHSERVICES must be '0' or '1' (got '${raw}')`,
  );
}

export function resolveEnvironment(
  env: Record<string, string | undefined>,
  platformRaw: string,
  archRaw: string,
  withMacosApp: boolean,
): ResolvedEnv {
  let platform: SupportedPlatform;
  if (platformRaw === 'darwin') {
    platform = 'darwin';
  } else if (platformRaw === 'linux') {
    platform = 'linux';
  } else {
    throw new RefusalError(
      `unsupported OS '${platformRaw}' (StitchWire runtime supports Linux and macOS only)`,
    );
  }

  let arch: SupportedArch;
  if (archRaw === 'arm64') {
    arch = 'arm64';
  } else if (archRaw === 'x64') {
    arch = 'x64';
  } else {
    throw new RefusalError(
      `unsupported architecture '${archRaw}' (supported: arm64, x64)`,
    );
  }

  if (withMacosApp && platform !== 'darwin') {
    throw new InstallerError('--with-macos-app is supported on macOS (darwin) only');
  }

  const repoRaw =
    env.STITCHWIRE_REPO && env.STITCHWIRE_REPO.length > 0
      ? env.STITCHWIRE_REPO
      : DEFAULT_REPO;
  const repo = validateRepo(repoRaw);

  // A caller that still pins this way would silently get the latest release instead of its pin.
  if (env.STITCHWIRE_VERSION) {
    throw new InstallerError('STITCHWIRE_VERSION is not read: pass --version <X.Y.Z>');
  }

  const releaseBase =
    env.STITCHWIRE_RELEASE_BASE && env.STITCHWIRE_RELEASE_BASE.length > 0
      ? env.STITCHWIRE_RELEASE_BASE
      : null;

  const home = env.HOME && env.HOME.length > 0 ? env.HOME : '';
  const prefix =
    env.STITCHWIRE_PREFIX && env.STITCHWIRE_PREFIX.length > 0
      ? env.STITCHWIRE_PREFIX
      : home
        ? join(home, '.local')
        : '';
  if (prefix.length === 0) {
    throw new InstallerError('STITCHWIRE_PREFIX or HOME must be set');
  }

  const appDir =
    env.STITCHWIRE_APP_DIR && env.STITCHWIRE_APP_DIR.length > 0
      ? env.STITCHWIRE_APP_DIR
      : home
        ? join(home, 'Applications')
        : '';
  if (withMacosApp && appDir.length === 0) {
    throw new InstallerError(
      'STITCHWIRE_APP_DIR or HOME must be set for --with-macos-app',
    );
  }

  const configDir =
    env.STITCHWIRE_CONFIG_DIR && env.STITCHWIRE_CONFIG_DIR.length > 0
      ? env.STITCHWIRE_CONFIG_DIR
      : home
        ? join(home, '.config', 'stitchwire')
        : '';

  const curlCaBundle =
    env.CURL_CA_BUNDLE && env.CURL_CA_BUNDLE.length > 0 ? env.CURL_CA_BUNDLE : null;
  const skipLaunchServices = parseSkipLaunchServices(env.STITCHWIRE_SKIP_LAUNCHSERVICES);

  return {
    platform,
    arch,
    home,
    repo,
    releaseBase,
    prefix,
    binDir: join(prefix, 'bin'),
    nativeDir: join(prefix, 'native'),
    appDir,
    configDir,
    curlCaBundle,
    skipLaunchServices,
    pathEnv: env.PATH ?? '',
  };
}

export function isDirInPath(pathEnv: string, binDir: string): boolean {
  return pathEnv.split(':').includes(binDir);
}

export type InstallJsonSummary = {
  tool: 'stitchwire';
  /** What happened to the version; `noop` means it was this one before. */
  action: 'installed' | 'updated' | 'noop';
  /** Null when no runtime that states a release was installed. */
  fromVersion: string | null;
  toVersion: string;
  /** Whether any file was written: a repair and an added app change files and keep the version. */
  changed: boolean;
  path: string;
  configured: boolean;
  /** Supervised services restarted onto `toVersion`; one that could not be confirmed has a warning. */
  restarted: string[];
  warnings: string[];
};

export function buildJsonSummary(params: {
  previousVersion: string | null;
  version: string;
  changed: boolean;
  binPath: string;
  configured: boolean;
  restarted: readonly string[];
  warnings: readonly string[];
}): InstallJsonSummary {
  const { previousVersion } = params;
  const fromVersion =
    previousVersion !== null && SEMVER_PATTERN.test(previousVersion)
      ? previousVersion
      : null;
  return {
    tool: 'stitchwire',
    action:
      fromVersion === null
        ? 'installed'
        : fromVersion === params.version
          ? 'noop'
          : 'updated',
    fromVersion,
    toVersion: params.version,
    changed: params.changed,
    path: params.binPath,
    configured: params.configured,
    restarted: [...params.restarted],
    warnings: [...params.warnings],
  };
}
