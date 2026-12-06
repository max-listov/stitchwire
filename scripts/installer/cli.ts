import { join } from 'node:path';

export const DEFAULT_REPO = 'max-listov/stitchwire';
const REPO_PATTERN = /^[A-Za-z0-9._-]+\/[A-Za-z0-9._-]+$/;
const VERSION_PIN_PATTERN = /^v?[0-9]+\.[0-9]+\.[0-9]+$/;

export const USAGE_TEXT = `Usage: install.sh [--json] [--pubkey <spki-pem-file>] [--with-macos-app] [--help]

Options:
  --json            Emit one JSON summary line on stdout (progress goes to stderr)
  --pubkey <file>   Verify SHA256SUMS.sig with an external Ed25519 SPKI PEM public key file
  --with-macos-app  On macOS, install signed StitchWire.app into $STITCHWIRE_APP_DIR
  -h, --help        Show this help text
`;

export class InstallerError extends Error {
  readonly exitCode: number;

  constructor(message: string, options?: { exitCode?: number; cause?: unknown }) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'InstallerError';
    this.exitCode = options?.exitCode ?? 1;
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
  pinnedVersion: string | null;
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

export function parseCliArgs(argv: readonly string[]): CliOptions {
  let jsonMode = false;
  let pubkeyFile: string | null = null;
  let withMacosApp = false;
  let help = false;

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === undefined) continue;
    if (arg === '--json') {
      jsonMode = true;
    } else if (arg === '--pubkey') {
      const next = argv[i + 1];
      if (next === undefined) {
        throw new InstallerError('--pubkey requires a path to an Ed25519 SPKI PEM public key file');
      }
      if (next.length === 0) {
        throw new InstallerError('--pubkey requires a non-empty file path');
      }
      pubkeyFile = next;
      i += 1;
    } else if (arg.startsWith('--pubkey=')) {
      const value = arg.slice('--pubkey='.length);
      if (value.length === 0) {
        throw new InstallerError('--pubkey requires a non-empty file path');
      }
      pubkeyFile = value;
    } else if (arg === '--with-macos-app') {
      withMacosApp = true;
    } else if (arg === '-h' || arg === '--help') {
      help = true;
    } else {
      throw new InstallerError(`unknown option: ${arg}`);
    }
  }

  return { jsonMode, pubkeyFile, withMacosApp, help };
}

export function validateRepo(repo: string): string {
  if (!REPO_PATTERN.test(repo)) {
    throw new InstallerError(`STITCHWIRE_REPO must be of the form owner/repo (got '${repo}')`);
  }
  const [owner, name] = repo.split('/');
  if (owner === '.' || owner === '..' || name === '.' || name === '..') {
    throw new InstallerError(`STITCHWIRE_REPO must be of the form owner/repo (got '${repo}')`);
  }
  return repo;
}

export function validatePinnedVersion(raw: string): string {
  if (!VERSION_PIN_PATTERN.test(raw)) {
    throw new InstallerError(`STITCHWIRE_VERSION must be of the form X.Y.Z or vX.Y.Z (got '${raw}')`);
  }
  return raw;
}

export function parseSkipLaunchServices(raw: string | undefined): boolean {
  if (raw === undefined || raw === '' || raw === '0') return false;
  if (raw === '1') return true;
  throw new InstallerError(`STITCHWIRE_SKIP_LAUNCHSERVICES must be '0' or '1' (got '${raw}')`);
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
    throw new InstallerError(
      `unsupported OS '${platformRaw}' (StitchWire runtime supports Linux and macOS only)`,
    );
  }

  let arch: SupportedArch;
  if (archRaw === 'arm64') {
    arch = 'arm64';
  } else if (archRaw === 'x64') {
    arch = 'x64';
  } else {
    throw new InstallerError(`unsupported architecture '${archRaw}' (supported: arm64, x64)`);
  }

  if (withMacosApp && platform !== 'darwin') {
    throw new InstallerError('--with-macos-app is supported on macOS (darwin) only');
  }

  const repoRaw = env.STITCHWIRE_REPO && env.STITCHWIRE_REPO.length > 0 ? env.STITCHWIRE_REPO : DEFAULT_REPO;
  const repo = validateRepo(repoRaw);

  const pinnedRaw =
    env.STITCHWIRE_VERSION && env.STITCHWIRE_VERSION.length > 0 ? env.STITCHWIRE_VERSION : null;
  const pinnedVersion = pinnedRaw === null ? null : validatePinnedVersion(pinnedRaw);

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
    throw new InstallerError('STITCHWIRE_APP_DIR or HOME must be set for --with-macos-app');
  }

  const configDir =
    env.STITCHWIRE_CONFIG_DIR && env.STITCHWIRE_CONFIG_DIR.length > 0
      ? env.STITCHWIRE_CONFIG_DIR
      : home
        ? join(home, '.config', 'stitchwire')
        : '';

  const curlCaBundle = env.CURL_CA_BUNDLE && env.CURL_CA_BUNDLE.length > 0 ? env.CURL_CA_BUNDLE : null;
  const skipLaunchServices = parseSkipLaunchServices(env.STITCHWIRE_SKIP_LAUNCHSERVICES);

  return {
    platform,
    arch,
    home,
    repo,
    pinnedVersion,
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
  previousVersion: string | null;
  installedVersion: string;
  changed: boolean;
  path: string;
  configured: boolean;
  warnings: string[];
};

export function buildJsonSummary(params: {
  previousVersion: string | null;
  installedVersion: string;
  changed: boolean;
  binPath: string;
  configured: boolean;
  pathWarning: string | null;
}): InstallJsonSummary {
  return {
    tool: 'stitchwire',
    previousVersion:
      params.previousVersion && params.previousVersion.length > 0 ? params.previousVersion : null,
    installedVersion: params.installedVersion,
    changed: params.changed,
    path: params.binPath,
    configured: params.configured,
    warnings: params.pathWarning ? [params.pathWarning] : [],
  };
}
