import { userInfo } from 'node:os';
import { basename, dirname, isAbsolute, join, resolve } from 'node:path';
import {
  type ProgramFolders,
  type ProgramKind,
  programFolders,
} from 'stitchkit/program/folders';
import { processEnv } from './env.ts';

/**
 * Local folder layout of StitchWire via `programFolders`:
 * - Account (`kind: 'user'`, macOS and non-root Linux): `<home>/.config/stitchwire` and
 *   `<home>/.local/state/stitchwire`.
 * - Linux machine service (`kind: 'machine'`, Linux root): `/etc/stitchwire` and
 *   `/var/lib/stitchwire/state` (with persistent data in `/var/lib/stitchwire`).
 */
export interface WirePathOptions {
  /**
   * Explicit layout kind (`'user'` or `'machine'`). When omitted: `'user'` whenever `homeDir` is
   * given or on non-Linux systems; on Linux without `homeDir`, `'machine'` when running as root
   * with the account's own home, `'user'` otherwise.
   */
  kind?: ProgramKind;
  /** Alternate root (`/` for `'machine'`, or home directory for `'user'`). */
  root?: string;
  /** Home directory the user layout is rooted in; implies `kind: 'user'` when `kind` is omitted. */
  homeDir?: string;
  /** Environment map inspected at call time; defaults to `process.env`. */
  env?: Readonly<Record<string, string | undefined>>;
  /** Platform override for deterministic callers and tests; defaults to `process.platform`. */
  platform?: NodeJS.Platform;
  /** Effective UID override for deterministic callers and tests; defaults to `process.geteuid?.()`. */
  euid?: number;
}

export interface WireDropInPathOptions extends WirePathOptions {
  /** Explicit absolute path to `node.json`; when supplied, drop-in directories resolve beside it. */
  configPath?: string;
}

/** The configuration file whose directory also holds the default drop-in directories. */
const NODE_CONFIG_FILE = 'node.json';

function accountHomeDir(): string | undefined {
  try {
    return userInfo().homedir;
  } catch {
    return undefined;
  }
}

/**
 * A path named for the agent's layout, which more than one process resolves: it must be absolute
 * and contain no NUL byte, since a relative one would resolve against each process's own working
 * directory — the writer's and the agent's differ. Invalid paths throw a `RangeError` naming `what`.
 */
export function absolutePath(what: string, path: string): string {
  if (!isAbsolute(path))
    throw new RangeError(
      `${what} must be an absolute path, not ${JSON.stringify(path.slice(0, 256))}: a relative one resolves against each process's own working directory`,
    );
  if (path.includes('\0')) throw new RangeError(`${what} must not contain a NUL byte`);
  return path;
}

/**
 * A path an operator set in the environment: its value verbatim, or `undefined` when the variable is
 * unset or empty. Empty counts as unset, as in the XDG base-directory convention; nothing is trimmed,
 * and a value that is not an absolute path is refused (`absolutePath`).
 */
export function envPath(
  name: 'STITCHWIRE_CONFIG_DIR' | 'STITCHWIRE_STATE_DIR' | 'STITCHWIRE_AGENT_SOCKET',
  env: Readonly<Record<string, string | undefined>> = processEnv,
): string | undefined {
  const value = env[name];
  return value === undefined || value === '' ? undefined : absolutePath(name, value);
}

/** Resolves whether StitchWire uses the account (`'user'`) or Linux machine (`'machine'`) layout. */
export function defaultWireProgramKind(options: WirePathOptions = {}): ProgramKind {
  if (options.kind !== undefined) return options.kind;
  if (options.homeDir !== undefined && options.homeDir !== '') return 'user';
  const platform = options.platform ?? process.platform;
  if (platform !== 'linux') return 'user';
  const euid = options.euid ?? process.geteuid?.();
  if (euid !== 0) return 'user';
  const env = options.env ?? processEnv;
  const envHome = env.HOME;
  if (envHome !== undefined && envHome !== '') {
    const accountHome = accountHomeDir();
    if (accountHome !== undefined && resolve(envHome) !== resolve(accountHome)) {
      return 'user';
    }
  }
  return 'machine';
}

function baseWireFolders(options: WirePathOptions): ProgramFolders {
  const kind = defaultWireProgramKind(options);
  if (kind === 'machine') {
    const root =
      options.root === undefined || options.root === '' ? undefined : options.root;
    return programFolders({
      name: 'stitchwire',
      kind: 'machine',
      ...(root !== undefined && { root }),
    });
  }
  const env = options.env ?? processEnv;
  const explicit =
    options.homeDir !== undefined && options.homeDir !== ''
      ? options.homeDir
      : options.root !== undefined && options.root !== ''
        ? options.root
        : env.HOME !== undefined && env.HOME !== '' && options.env !== undefined
          ? env.HOME
          : undefined;
  return programFolders({
    name: 'stitchwire',
    kind: 'user',
    ...(explicit !== undefined && { root: explicit }),
  });
}

/**
 * StitchWire's `ProgramFolders` with `STITCHWIRE_CONFIG_DIR` and `STITCHWIRE_STATE_DIR` applied
 * when present, evaluated at call time.
 */
export function defaultProgramFolders(options: WirePathOptions = {}): ProgramFolders {
  const base = baseWireFolders(options);
  const configOverride = envPath('STITCHWIRE_CONFIG_DIR', options.env);
  const stateOverride = envPath('STITCHWIRE_STATE_DIR', options.env);
  if (configOverride === undefined && stateOverride === undefined) return base;
  const config = configOverride ?? base.config;
  const state = stateOverride ?? base.state;
  return Object.freeze({
    ...base,
    config,
    state,
    socket(file: string): string {
      return join(state, file);
    },
  });
}

/** Default directory holding `node.json`, `settings.json` and drop-in subdirectories, evaluated at call time. */
export function defaultConfigDir(options: WirePathOptions = {}): string {
  return defaultProgramFolders(options).config;
}

/** Default directory holding `agent.sock`, settings journals and local state, evaluated at call time. */
export function defaultStateDir(options: WirePathOptions = {}): string {
  return defaultProgramFolders(options).state;
}

/**
 * Default local Unix door socket path (`agent.sock`), evaluated at call time.
 * Precedence: `STITCHWIRE_AGENT_SOCKET` > `STITCHWIRE_STATE_DIR/agent.sock` >
 * `<state>/agent.sock` (`~/.local/state/stitchwire/agent.sock` for user, `/var/lib/stitchwire/state/agent.sock` for Linux machine).
 * An agent whose `node.json` names another `agentSocket` is reached only at that path.
 */
export function defaultWireSocketPath(options: WirePathOptions = {}): string {
  return (
    envPath('STITCHWIRE_AGENT_SOCKET', options.env) ??
    join(defaultStateDir(options), 'agent.sock')
  );
}

/** Default `node.json` path, evaluated at call time (`STITCHWIRE_CONFIG_DIR/node.json` > default). */
export function defaultNodeConfigPath(options: WirePathOptions = {}): string {
  return join(defaultConfigDir(options), NODE_CONFIG_FILE);
}

/**
 * The drop-in directory an agent reads by default for the configuration at `configPath`, or
 * `undefined` when that configuration has none. Only a file named `node.json` has default drop-in
 * directories, beside it: two configurations in one directory never share one. An agent started from
 * another file reads drop-in declarations only where its `dropInDir` names them.
 */
export function dropInDirBeside(
  configPath: string,
  kind: 'services.d' | 'events.d',
): string | undefined {
  const absolute = resolve(configPath);
  return basename(absolute) === NODE_CONFIG_FILE
    ? join(dirname(absolute), kind)
    : undefined;
}

function defaultDropInDir(
  options: WireDropInPathOptions,
  kind: 'services.d' | 'events.d',
): string {
  const configPath =
    options.configPath === undefined || options.configPath === ''
      ? defaultNodeConfigPath(options)
      : absolutePath('configPath', options.configPath);
  const dir = dropInDirBeside(configPath, kind);
  if (dir === undefined)
    throw new RangeError(
      `${configPath} has no default drop-in directory: only ${NODE_CONFIG_FILE} has one; pass the dropInDir its agent reads`,
    );
  return dir;
}

/** Default drop-in directory for owner service declarations (`services.d` beside `node.json`). */
export function defaultServiceDropInDir(options: WireDropInPathOptions = {}): string {
  return defaultDropInDir(options, 'services.d');
}

/** Default drop-in directory for owner topic descriptors (`events.d` beside `node.json`). */
export function defaultEventDropInDir(options: WireDropInPathOptions = {}): string {
  return defaultDropInDir(options, 'events.d');
}
