/**
 * The halves of the wire as systemd services: the agent as `stitchwire-agent` and the broker as
 * `stitchwire-broker`, each a name of the one installed program. Writing the unit, starting it and going
 * back when the new one does not answer are StitchKit's (`createSystemdService`); what StitchWire
 * decides is here: how its unit looks, which units of a machine are its own, and what an owner's
 * setting in one of them is worth.
 */

import { existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import { readJsonFileSync } from 'stitchkit/files';
import {
  createDefaultSystemdHostAdapter,
  createSystemdService,
  type SystemdHostAdapter,
  type SystemdScope,
} from 'stitchkit/service-host';
import { z } from 'zod';
import { UnixSocketPathSchema } from '../../../contracts/src/protocol/paths.ts';
import { errnoOf } from '../../../local-client/src/errno.ts';
import {
  defaultConfigDir,
  defaultStateDir,
  type WirePathOptions,
} from '../../../local-client/src/paths.ts';
import { MAX_CONFIG_FILE_BYTES } from '../config/io.ts';
import { loadEffectiveBrokerConfig } from '../config/settings.ts';
import { SERVICE_BUN, serviceBun } from '../service/bun.ts';
import {
  agentReading,
  brokerReading,
  type Half,
  type HalfReading,
  type HalfRole,
  type ReadHalf,
  readingNow,
  readyAs,
} from '../service/half.ts';
import {
  commandsIn,
  type KeptSettings,
  readUnitText,
  UnitTextError,
} from './unit-text.ts';

/** Where `systemctl` is on every system StitchKit supports. */
const SYSTEMCTL_PATH = '/usr/bin/systemctl';
const PRODUCT = 'stitchwire';
/** A server busy with an upgrade of several tools still starts a half well inside this. */
const READY_TIMEOUT_MS = 60_000;

/** Where the units of a machine's owner are, and the only place StitchKit writes one to. */
export const unitDirectory = (scope: SystemdScope, home: string): string =>
  scope === 'system' ? '/etc/systemd/system' : join(home, '.config/systemd/user');

/** The unit of a half, unless the machine has given it another name. */
export const unitNameOf = (role: HalfRole): string => `${PRODUCT}-${role}.service`;

/** Everything a unit of this product says that differs between machines. */
export type HalfUnit = {
  scope: SystemdScope;
  unit: string;
  role: HalfRole;
  config: string;
  environment: Record<string, string>;
  settings: KeptSettings;
};

/** A unit as a new installation writes it. */
export function newUnit(
  role: HalfRole,
  {
    scope,
    unit = unitNameOf(role),
    config,
    stateDir,
    home = homedir(),
  }: {
    scope: SystemdScope;
    unit?: string;
    config: string;
    stateDir: string;
    home?: string;
  },
): HalfUnit {
  return {
    ...{ scope, unit, role, config },
    environment: {
      STITCHWIRE_CONFIG_DIR: dirname(config),
      STITCHWIRE_STATE_DIR: stateDir,
      ...serviceBun(home),
    },
    settings: {
      // The configuration holds the token of a node, and the audit of a broker says who called whom.
      umask: '0077',
      noNewPrivileges: true,
      // An agent runs the programs its configuration names, wherever they are. A broker runs none, so
      // the files of the system are closed to it; the manager of a user cannot always do that. Under
      // `full`, `/etc` is read-only unless `ReadWritePaths` names the broker's configuration and
      // state directories where its fleet copy and audit journal are written.
      ...(role === 'broker' &&
        scope === 'system' && {
          privateTmp: true,
          protectSystem: 'full' as const,
          readWritePaths: [...new Set([dirname(config), stateDir])],
        }),
    },
  };
}

/** The unit file of a half, but for what StitchKit decides and for its command. */
export const unitOf = ({ role, environment, settings }: HalfUnit) => ({
  description: `StitchWire ${role}`,
  after: ['network-online.target'],
  wants: ['network-online.target'],
  // A machine without its half is out of reach, and nobody is watching at 04:00.
  restartSec: 2,
  timeoutStopSec: 30,
  environment,
  ...settings,
});

const AgentDoorSchema = z.looseObject({ agentSocket: UnixSocketPathSchema.optional() });

function unitLayout(
  scope: SystemdScope,
  environment: Readonly<Record<string, string>>,
  user: string | undefined,
  home: string,
): WirePathOptions {
  const isRootSystemUnit =
    scope === 'system' &&
    (user === undefined || user === 'root') &&
    (environment.HOME === undefined || environment.HOME === home);
  return isRootSystemUnit
    ? { kind: 'machine', env: environment }
    : { homeDir: environment.HOME ?? home, env: environment };
}

/** The door of the agent that runs with this configuration, which need not be the one of this process. */
function doorOf(
  { scope, config, environment, settings }: HalfUnit,
  home: string,
): string {
  const named = readJsonFileSync(config, AgentDoorSchema, {
    limit: MAX_CONFIG_FILE_BYTES,
  });
  const stateDir = defaultStateDir(unitLayout(scope, environment, settings.user, home));
  return named.agentSocket ?? join(stateDir, 'agent.sock');
}

/**
 * The file that is started: a name of the program for this service, so that a list of processes says
 * whose each one is. StitchKit makes it beside the program.
 */
export const programOf = (program: string, unit: string, role: HalfRole): string =>
  join(dirname(program), `${basename(unit, '.service')}.programs`, `${PRODUCT}-${role}`);

/** Where the unit of a release up to 0.67 stays when a later one takes its place. */
const EARLIER_UNIT_SUFFIX = '.before';

export type SystemdHalfOptions = {
  /** The installed program, by the name that stays: `~/.local/bin/stitchwire`. */
  program: string;
  /** The release it is. */
  version: string;
  home?: string;
  readyTimeoutMs?: number;
  adapter?: SystemdHostAdapter;
  /** Default: the door or the port its configuration names. */
  read?: ReadHalf;
};

export function createSystemdHalf(
  described: HalfUnit,
  options: SystemdHalfOptions,
): Half {
  const { program, version, home = homedir() } = options;
  const adapter = options.adapter ?? createDefaultSystemdHostAdapter();
  const { scope, unit, role, config } = described;
  const read =
    options.read ??
    (role === 'agent'
      ? agentReading(() => doorOf(described, home))
      : brokerReading(() => loadEffectiveBrokerConfig(config)));
  let before: HalfReading | null = null;
  const service = createSystemdService({
    name: basename(unit, '.service'),
    scope,
    program: { path: program, args: [role, '--config', config] },
    processes: { product: PRODUCT, role },
    unit: unitOf(described),
    // Up to 0.67 the unit ran this file through Bun.
    movedFrom: [program],
    ready: readyAs(version, read, () => before?.connected === true),
    readyTimeoutMs: options.readyTimeoutMs ?? READY_TIMEOUT_MS,
    homeDirectory: home,
    adapter,
  });

  /**
   * A release up to 0.67 can write no unit, so once the service has moved, a copy of its unit is the only
   * way back to it. Only the owner reads the copy: a unit may hold secrets in its environment.
   */
  async function keepEarlierUnit(): Promise<string | null> {
    const path = join(unitDirectory(scope, home), unit);
    const bytes = await adapter.readFile(path);
    if (bytes === null) return null;
    const isEarlier = commandsIn(new TextDecoder().decode(bytes), home).some((command) =>
      command.includes(program),
    );
    if (!isEarlier) return null;
    await adapter.writeFileAtomic(`${path}${EARLIER_UNIT_SUFFIX}`, bytes, {
      mode: 0o600,
    });
    return `${path}${EARLIER_UNIT_SUFFIX}`;
  }

  return {
    ...{ name: unit, role, read, program: programOf(program, unit, role) },
    async status() {
      const { installed, running, pid, lastExit, startsAtBoot, unfinished, logCommand } =
        await service.status();
      return {
        ...{ installed, running, pid, lastExit, unfinished, log: logCommand },
        remark:
          installed && !startsAtBoot
            ? 'it ends with the last login of this account: `sudo loginctl enable-linger`'
            : null,
      };
    },
    isCurrent: service.isCurrent,
    async install(how) {
      before = await readingNow(read);
      const kept = await keepEarlierUnit();
      try {
        const { action, pid } = await service.install(how);
        return { action, pid };
      } catch (error) {
        // The earlier unit is in its place again and needs no copy.
        if (kept !== null) await adapter.removeFile(kept);
        throw error;
      }
    },
    owns: service.owns,
    uninstall: service.uninstall,
  };
}

/** A unit of this machine that runs a half from the installed program, and whether it is to run. */
export type StandingUnit = { described: HalfUnit; isWanted: boolean };

const SHOWN = ['Id', 'ActiveState', 'FragmentPath', 'ExecStart'];
/** `inactive` is a service its owner stopped, `failed` one that systemd gave up on. */
const WANTED = new Set(['active', 'activating', 'reloading']);

/** The bytes of a unit, null when it is gone, and the refusal itself when this account may not read it. */
async function readUnit(
  adapter: SystemdHostAdapter,
  path: string,
): Promise<Uint8Array | null | Error> {
  try {
    return await adapter.readFile(path);
  } catch (error) {
    if (error instanceof Error && errnoOf(error) === 'EACCES') return error;
    throw error;
  }
}

/**
 * The units of this machine that run the installed program, under any name and in both managers. Up to
 * 0.67 they were written by hand, from a template or by an enrollment, and named Bun before the program.
 */
export async function standingUnits(options: {
  program: string;
  home?: string;
  adapter?: SystemdHostAdapter;
}): Promise<StandingUnit[]> {
  const { program, home = homedir() } = options;
  const adapter = options.adapter ?? createDefaultSystemdHostAdapter();
  const found: StandingUnit[] = [];
  for (const scope of ['system', 'user'] as const) {
    // systemd forgets a service that does not run, and then a pattern does not find it: its file does.
    const directory = unitDirectory(scope, home);
    const names: string[] = [];
    for (const name of (await adapter.listDir(directory)) ?? []) {
      if (!name.endsWith('.service') || name.endsWith('@.service')) continue;
      const bytes = await readUnit(adapter, join(directory, name));
      // systemd says what a closed unit starts: any account may ask it.
      if (
        bytes instanceof Error ||
        (bytes !== null && new TextDecoder().decode(bytes).includes(basename(program)))
      )
        names.push(name);
    }
    const { exitCode, stdout } = await adapter.runCommand(SYSTEMCTL_PATH, [
      ...(scope === 'user' ? ['--user'] : []),
      ...['show', '--no-pager', `--property=${SHOWN.join(',')}`, '*.service', ...names],
    ]);
    // A machine without this manager runs nothing under it.
    if (exitCode !== 0) continue;
    const seen = new Set<string>();
    for (const block of stdout.split('\n\n')) {
      const shown = new Map(
        block.split('\n').map((line): [string, string] => {
          const at = line.indexOf('=');
          return [line.slice(0, at), line.slice(at + 1)];
        }),
      );
      const [unit = '', state = '', path = '', started = ''] = SHOWN.map((name) =>
        shown.get(name),
      );
      // Named by its file and found by the pattern, or under an alias.
      if (seen.has(unit)) continue;
      seen.add(unit);
      // Its file decides: a command that an owner put over it must be refused by name, not passed over.
      // The names of a service stand in a folder called after its unit, which an owner may have named.
      const isNamed = names.includes(unit) || started.includes(`${dirname(program)}/`);
      if (path === '' || !isNamed) continue;
      const bytes = await readUnit(adapter, path);
      if (bytes === null) continue;
      if (bytes instanceof Error) {
        // Another program's closed unit is no concern of this one; its own is not passed over in silence.
        const words = started.split(/[\s=;]+/);
        const files = [
          ...[program, programOf(program, unit, 'agent')],
          programOf(program, unit, 'broker'),
        ];
        if (files.some((file) => words.includes(file))) throw bytes;
        continue;
      }
      const described = describeUnit(
        new TextDecoder().decode(bytes),
        { scope, unit },
        program,
        home,
      );
      if (described !== null) found.push({ described, isWanted: WANTED.has(state) });
    }
  }
  // A node reconnects to a broker that is already up.
  return found.sort(
    (left, right) =>
      Number(right.described.role === 'broker') -
      Number(left.described.role === 'broker'),
  );
}

/** What a unit file says of a half of this program; null when it starts something else. */
export function describeUnit(
  text: string,
  { scope, unit }: Pick<HalfUnit, 'scope' | 'unit'>,
  program: string,
  home = homedir(),
): HalfUnit | null {
  const halfOf = (command: readonly string[]) => {
    const at = command.findIndex((word) => word === 'agent' || word === 'broker');
    const role: HalfRole = command[at] === 'broker' ? 'broker' : 'agent';
    const started = command[at - 1];
    const isOurs = started === program || started === programOf(program, unit, role);
    return isOurs ? { at, role } : null;
  };
  // What the unit of another program says is no concern of this one.
  if (!commandsIn(text, home).some(halfOf)) return null;
  try {
    const { command, environment: named, kept } = readUnitText(text, home);
    const half = halfOf(command);
    if (half === null) return null;
    const { at, role } = half;
    const [flag, configured, ...rest] = command.slice(at + 1);
    if ((flag !== undefined && flag !== '--config') || rest.length > 0)
      throw new UnitTextError(`starts ${role} with ${command.slice(at + 1).join(' ')}`);
    const { STITCHKIT_SERVICE_PROGRAMS: _, ...environment } = named;
    const layout = unitLayout(scope, environment, kept.user, home);
    const file = role === 'agent' ? 'node.json' : 'broker.json';
    // The Bun that ran the half is the one its commands found.
    const bun = environment[SERVICE_BUN] ?? (at === 2 ? command[0] : undefined);
    // Releases up to 0.67 ran through Bun without `--config` and read `<home>/.config/stitchwire/`;
    // keep that path when migrating their unit instead of switching it to `/etc/stitchwire/` unread.
    const defaultLayout =
      at === 2 && layout.kind === 'machine'
        ? { homeDir: environment.HOME ?? home, env: environment }
        : layout;
    return {
      ...{ scope, unit, role },
      config: configured ?? join(defaultConfigDir(defaultLayout), file),
      environment: { ...environment, ...serviceBun(home, bun) },
      settings: kept,
    };
  } catch (error) {
    if (!(error instanceof UnitTextError)) throw error;
    throw new Error(
      `${unit} ${error.message}, which this version would lose: remove it from the unit and run the installation again`,
      { cause: error },
    );
  }
}

/** Whether systemd runs this machine at all; a container or a Mac has none. */
export const hasSystemd = (): boolean => existsSync('/run/systemd/system');
