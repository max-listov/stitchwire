import { compareVersions, InstallerError, RefusalError } from './cli.ts';
import { type ProcessRunner, throwIfAborted } from './process.ts';

/** Each broker has five seconds inside the command; the rest is the runtime's own start. */
const BRIEF_TIMEOUT_MS = 30_000;

export type Role = 'node' | 'broker';
export type Daemon = {
  role: Role;
  running: boolean;
  version: string | null;
  connected: boolean | null;
};

/** What this installer reads of `stitchwire status --brief --json`; other fields are not its business. */
export type Brief = {
  update: { maxVersion: string; reason: string } | null;
  daemons: Daemon[];
  /** Whether every broker of the node stated its release. False too when the node's brokers are unknown. */
  brokersKnown: boolean;
};

const field = (value: unknown, name: string): unknown =>
  typeof value === 'object' && value !== null ? Reflect.get(value, name) : undefined;

function parseDaemon(value: unknown): Daemon | null {
  const role = field(value, 'role');
  const running = field(value, 'running');
  const version = field(value, 'version');
  const connected = field(value, 'connected');
  if (role !== 'node' && role !== 'broker') return null;
  if (typeof running !== 'boolean') return null;
  return {
    role,
    running,
    version: typeof version === 'string' ? version : null,
    connected: typeof connected === 'boolean' ? connected : null,
  };
}

function parseBrief(text: string): Brief | null {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return null;
  }
  const update = field(value, 'update');
  const maxVersion = field(update, 'maxVersion');
  const reason = field(update, 'reason');
  const daemons = field(value, 'daemons');
  const brokers = field(value, 'brokers');
  if (
    field(value, 'tool') !== 'stitchwire' ||
    !Array.isArray(daemons) ||
    !Array.isArray(brokers)
  )
    return null;
  if (update !== null && (typeof maxVersion !== 'string' || typeof reason !== 'string'))
    return null;
  const parsed = daemons.map(parseDaemon);
  if (parsed.some((daemon) => daemon === null)) return null;
  return {
    update:
      typeof maxVersion === 'string' && typeof reason === 'string'
        ? { maxVersion, reason }
        : null,
    daemons: parsed.filter((daemon) => daemon !== null),
    brokersKnown:
      brokers.length > 0 &&
      brokers.every((broker) => typeof field(broker, 'version') === 'string'),
  };
}

/** Ask a runtime file on this machine; null when it does not know the command or does not answer it. */
export async function readBrief(params: {
  binary: string;
  bunExecPath: string;
  env: Record<string, string | undefined>;
  runner: ProcessRunner;
  signal?: AbortSignal;
}): Promise<Brief | null> {
  const { binary, bunExecPath, env, runner, signal } = params;
  const shown = await runner(
    [bunExecPath, '--no-install', binary, 'status', '--brief', '--json'],
    {
      timeoutMs: BRIEF_TIMEOUT_MS,
      env,
      signal,
    },
  );
  throwIfAborted(signal);
  return shown.exitCode === 0 && !shown.timedOut ? parseBrief(shown.stdout) : null;
}

/**
 * The product's own rule: a node never runs ahead of its brokers. The staged runtime states the
 * ceiling, so the rule holds from the first upgrade to a release that knows it, whatever is
 * installed. A broker's machine is not held back: its operator is the one who runs this script, and
 * the broker goes first.
 */
export function refuseAboveCeiling(brief: Brief | null, version: string): void {
  if (brief === null)
    throw new RefusalError(
      `stitchwire ${version} cannot say which version this machine may run`,
    );
  const { update } = brief;
  if (update === null || brief.daemons.some((daemon) => daemon.role === 'broker')) return;
  if (!brief.brokersKnown)
    throw new RefusalError(`not upgrading to ${version}: ${update.reason}`);
  const order = compareVersions(version, update.maxVersion);
  if (order === null)
    throw new InstallerError(
      `cannot compare ${version} with the ceiling '${update.maxVersion}'`,
    );
  if (order > 0)
    throw new RefusalError(
      `not upgrading to ${version}: ${update.reason}; the highest version is ${update.maxVersion} (--version ${update.maxVersion})`,
    );
}
