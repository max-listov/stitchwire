import { readFileSync } from 'node:fs';
import type { Brief, Role } from './brief.ts';
import { InstallerError, type InstallerLogger, RefusalError } from './cli.ts';
import { type ProcessRunner, throwIfAborted } from './process.ts';

const QUERY_TIMEOUT_MS = 15_000;
/** The unit gives its process 30 seconds to stop; a restart command returns after that and a start. */
const RESTART_TIMEOUT_MS = 60_000;
/** A restarted agent opens its door in a second and reaches its brokers within a few reconnects. */
const CONFIRM_DEADLINE_MS = 60_000;
const CONFIRM_INTERVAL_MS = 1_000;

/** A running service whose process executes the installed runtime file, under any unit name. */
export type SupervisedService = {
  name: string;
  role: Role;
  restart: readonly string[];
};

/** `<runtime file> agent|broker` inside a command line; the path is matched whole. */
function roleOf(commandLine: string, runtime: string): Role | null {
  for (const [verb, role] of [
    ['agent', 'node'],
    ['broker', 'broker'],
  ] as const) {
    if (` ${commandLine} `.includes(` ${runtime} ${verb} `)) return role;
  }
  return null;
}

type Query = (argv: readonly string[]) => Promise<string>;

/** `systemctl show` prints one block per unit; only a unit systemd keeps up is one to restart. */
async function systemdServices(
  runtime: string,
  query: Query,
): Promise<SupervisedService[]> {
  const found: SupervisedService[] = [];
  for (const scope of [[], ['--user']]) {
    const shown = await query([
      'systemctl',
      ...scope,
      'show',
      '--property=Id,ActiveState,ExecStart',
      '--no-pager',
      '*.service',
    ]);
    for (const block of shown.split('\n\n')) {
      const properties = new Map(
        block.split('\n').map((line): [string, string] => {
          const at = line.indexOf('=');
          return [line.slice(0, at), line.slice(at + 1)];
        }),
      );
      const name = properties.get('Id');
      const role = roleOf(properties.get('ExecStart') ?? '', runtime);
      const state = properties.get('ActiveState');
      if (
        name === undefined ||
        role === null ||
        (state !== 'active' && state !== 'activating')
      )
        continue;
      if (runsInsideUnit(name)) refuseInside(name);
      found.push({
        name,
        role,
        restart: ['systemctl', ...scope, '--no-ask-password', 'restart', name],
      });
    }
  }
  return found;
}

function runsInsideUnit(unit: string): boolean {
  try {
    return readFileSync('/proc/self/cgroup', 'utf8').split(/[/\n]/).includes(unit);
  } catch {
    return false;
  }
}

/** Restarting a service kills what runs inside it: this installer would die halfway through. */
function refuseInside(name: string): never {
  throw new RefusalError(
    `this installer runs inside ${name}, which the upgrade restarts: run it from a terminal or over SSH`,
  );
}

type Process = { parent: number; command: string };

/**
 * launchd names a job by its pid. The job's process is the runtime or its launcher, and the launcher
 * carries the same command line in its arguments, so either is found by the file it runs.
 */
async function launchdServices(
  runtime: string,
  query: Query,
  uid: number,
): Promise<SupervisedService[]> {
  const processes = new Map<number, Process>();
  for (const line of (await query(['ps', '-axww', '-o', 'pid=,ppid=,command='])).split(
    '\n',
  )) {
    const match = /^\s*(\d+)\s+(\d+)\s+(.*)$/.exec(line);
    if (match)
      processes.set(Number(match[1]), {
        parent: Number(match[2]),
        command: match[3] ?? '',
      });
  }
  const ancestors = new Set<number>();
  for (
    let pid = process.pid;
    pid > 1 && !ancestors.has(pid);
    pid = processes.get(pid)?.parent ?? 0
  )
    ancestors.add(pid);

  const roles = new Map<number, Role>();
  for (const [pid, { command }] of processes) {
    const role = roleOf(command, runtime);
    if (role !== null) roles.set(pid, role);
  }
  if (roles.size === 0) return [];
  const found: SupervisedService[] = [];
  for (const line of (await query(['launchctl', 'list'])).split('\n')) {
    const [pid, , label] = line.split('\t');
    const role = roles.get(Number(pid));
    if (label === undefined || role === undefined) continue;
    if (ancestors.has(Number(pid))) refuseInside(label);
    const domain = uid === 0 ? 'system' : `gui/${uid}`;
    found.push({
      name: label,
      role,
      restart: ['launchctl', 'kickstart', '-k', `${domain}/${label}`],
    });
  }
  return found;
}

/** The services this upgrade has to restart, broker first: a node reconnects to a broker already up. */
export async function findServices(params: {
  platform: 'darwin' | 'linux';
  runtime: string;
  runner: ProcessRunner;
  signal?: AbortSignal;
}): Promise<SupervisedService[]> {
  const { platform, runtime, runner, signal } = params;
  const query: Query = async (argv) => {
    try {
      const shown = await runner(argv, { timeoutMs: QUERY_TIMEOUT_MS, signal });
      return shown.exitCode === 0 ? shown.stdout : '';
    } catch {
      // A machine without this supervisor runs nothing under it.
      return '';
    } finally {
      throwIfAborted(signal);
    }
  };
  const found =
    platform === 'linux'
      ? await systemdServices(runtime, query)
      : await launchdServices(runtime, query, process.getuid?.() ?? 0);
  return found.sort(
    (left, right) => Number(right.role === 'broker') - Number(left.role === 'broker'),
  );
}

export async function restartService(
  service: SupervisedService,
  runner: ProcessRunner,
  signal?: AbortSignal,
): Promise<void> {
  const restarted = await runner(service.restart, {
    timeoutMs: RESTART_TIMEOUT_MS,
    signal,
  });
  throwIfAborted(signal);
  if (restarted.exitCode !== 0 || restarted.timedOut) {
    const detail = restarted.stderr.trim().split('\n').at(-1);
    throw new InstallerError(
      `cannot restart ${service.name}${detail ? `: ${detail}` : ''}`,
    );
  }
}

/** Why the restarted services do not prove the upgrade yet; null once they do. */
function unconfirmed(params: {
  services: readonly SupervisedService[];
  before: Brief;
  now: Brief | null;
  version: string;
}): string | null {
  const { services, before, now, version } = params;
  for (const { name, role } of services) {
    const was = before.daemons.find((daemon) => daemon.role === role);
    // The default configuration names no such half: the service runs another one, unseen from here.
    if (was === undefined) continue;
    const is = now?.daemons.find((daemon) => daemon.role === role);
    if (is === undefined || !is.running) return `${name} does not answer`;
    if (is.version !== version)
      return `${name} still runs ${is.version ?? 'an unknown version'}`;
    if (was.connected === true && is.connected !== true)
      return `${name} did not reconnect to a broker`;
  }
  return null;
}

/** Wait until every restarted service runs `version` and a node that was on the wire is back on it. */
export async function confirmServices(params: {
  services: readonly SupervisedService[];
  before: Brief;
  version: string;
  read: () => Promise<Brief | null>;
  logger: InstallerLogger;
  signal?: AbortSignal;
  deadlineMs?: number;
}): Promise<void> {
  const { services, before, version, read, logger, signal } = params;
  const deadline = Date.now() + (params.deadlineMs ?? CONFIRM_DEADLINE_MS);
  while (true) {
    const reason = unconfirmed({ services, before, now: await read(), version });
    throwIfAborted(signal);
    if (reason === null) break;
    if (Date.now() >= deadline)
      throw new InstallerError(`the upgrade to ${version} did not hold: ${reason}`);
    await Bun.sleep(CONFIRM_INTERVAL_MS);
  }
  for (const { name } of services) logger.say(`${name}: restarted, runs ${version}`);
}
