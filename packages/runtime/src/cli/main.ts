#!/usr/bin/env bun
/**
 * stitchwire — one program that is whichever half of the wire you point it at.
 *
 * `broker` routes, `agent` connects and serves, everything else is a thin client of the local
 * agent's Unix socket. Deliberately no second connection path for the CLI: if `call` dialled the
 * broker itself, a fleet would have two authentication surfaces and two places to look when one of
 * them stops working.
 */

import { bootstrapPackageProcess } from 'stitchkit/process/bootstrap';
import { loadOnDemand } from '../../../contracts/src/protocol/load-on-demand.ts';
import { processEnv } from '../../../local-client/src/env.ts';
import { RELEASE_VERSION } from '../release-version.ts';
import { CliExitError } from './io.ts';
import type { CliStepRecorder } from './step-outcome.ts';

type Command = (
  argv: string[],
  json: boolean,
  record?: CliStepRecorder,
) => number | Promise<number>;

// load-on-demand: `--version` answers without the texts of the other commands.
const help: Command = async () => {
  const { HELP } = await loadOnDemand(() => import('./help.ts'))();
  console.log(HELP);
  return 0;
};
const version: Command = () => {
  console.log(RELEASE_VERSION);
  return 0;
};

// load-on-demand: the agent starts this program once more for every command of a caller, and that start would pay for loading the whole of it.
const COMMANDS: Readonly<Record<string, Command>> = {
  ...{ help, '--help': help, '-h': help, version, '--version': version },
  init: async (argv) =>
    (await loadOnDemand(() => import('./commands/init.ts'))()).runInit(argv),
  keygen: async () =>
    (await loadOnDemand(() => import('./commands/config.ts'))()).runKeygen(),
  async config(argv) {
    const update = await loadOnDemand(() => import('./commands/config-update.ts'))();
    if (argv[1] === 'update') return update.runConfigUpdate(argv);
    if (argv[1] === 'inspect') return update.runConfigInspect(argv);
    return (await loadOnDemand(() => import('./commands/config.ts'))()).runConfigValidate(
      argv,
    );
  },
  broker: async (argv) =>
    (await loadOnDemand(() => import('./commands/broker.ts'))()).runBroker(argv),
  agent: async (argv) =>
    (await loadOnDemand(() => import('./commands/agent.ts'))()).runAgent(argv),
  parcels: async (argv) =>
    (await loadOnDemand(() => import('./commands/parcels.ts'))()).runParcels(argv),
  service: async (argv, _, record) =>
    (await loadOnDemand(() => import('./commands/service.ts'))()).runService(
      argv.slice(1),
      record,
    ),
  settings: async (argv) =>
    (await loadOnDemand(() => import('./commands/settings.ts'))()).runSettings(argv),
  fleet: async (argv, _, record) =>
    (await loadOnDemand(() => import('./fleet.ts'))()).runFleet(argv.slice(1), record),
  enroll: async (argv, _, record) =>
    (await loadOnDemand(() => import('./enroll.ts'))()).runEnroll(argv.slice(1), record),
  connect: async (argv, _, record) =>
    (await loadOnDemand(() => import('./commands/connect.ts'))()).runConnect(
      argv.slice(1),
      record,
    ),
  call: async (argv, json, record) =>
    (await loadOnDemand(() => import('./commands/call.ts'))()).runCall(
      argv,
      json,
      record,
    ),
  stream: async (argv, json, record) =>
    (await loadOnDemand(() => import('./commands/stream.ts'))()).runStream(
      argv,
      json,
      record,
    ),
  'ssh-proxy': async (argv) =>
    (await loadOnDemand(() => import('./commands/ssh-proxy.ts'))()).runSshProxy(argv),
  events: async (argv, json, record) =>
    (await loadOnDemand(() => import('./commands/events.ts'))()).runEvents(
      argv,
      json,
      record,
    ),
  device: async (argv, _, record) =>
    (await loadOnDemand(() => import('./commands/device.ts'))()).runDevice(
      argv.slice(1),
      record,
    ),
  doctor: async (argv, _, record) =>
    (await loadOnDemand(() => import('./doctor.ts'))()).runDoctor(argv.slice(1), record),
  status: async (argv, json, record) =>
    argv.includes('--brief')
      ? (await loadOnDemand(() => import('./commands/status-brief.ts'))()).runBriefStatus(
          record,
        )
      : (await loadOnDemand(() => import('./commands/status.ts'))()).runStatus(
          'status',
          json,
          record,
        ),
  nodes: async (_, json, record) =>
    (await loadOnDemand(() => import('./commands/status.ts'))()).runStatus(
      'nodes',
      json,
      record,
    ),
};

const SKIP_STEP_COMMANDS = new Set([
  'help',
  '--help',
  '-h',
  'version',
  '--version',
  'broker',
  'agent',
  'parcels',
  'settings',
  'ssh-proxy',
]);

/** Help, version, `--dry-run` and long-running commands that run until stopped are not steps. */
function isStepExcluded(argv: readonly string[], head: readonly string[]): boolean {
  const cmd = argv[0] ?? 'help';
  if (SKIP_STEP_COMMANDS.has(cmd)) return true;
  if (cmd === 'events' && argv[1] === 'subscribe') return true;
  if (head.includes('--dry-run')) return true;
  return false;
}

async function dispatch(
  argv: string[],
  cmd: string,
  json: boolean,
  record?: CliStepRecorder,
): Promise<number> {
  const command = Object.hasOwn(COMMANDS, cmd) ? COMMANDS[cmd] : undefined;
  if (command !== undefined) return command(argv, json, record);
  console.error(`unknown command '${cmd}'\n`);
  await help(argv, json);
  record?.({ state: 'refused', code: 'UNKNOWN_COMMAND' });
  return 1;
}

async function main(): Promise<number> {
  const argv = process.argv.slice(2);
  const cmd = argv[0] ?? 'help';
  const separator = argv.indexOf('--');
  const head = separator < 0 ? argv : argv.slice(0, separator);
  const json = head.includes('--json');

  if (isStepExcluded(argv, head) || processEnv.STITCHKIT_STEPS === undefined) {
    try {
      return await dispatch(argv, cmd, json);
    } catch (error) {
      if (error instanceof CliExitError) {
        console.error(error.message);
        return error.exitCode;
      }
      throw error;
    }
  }

  // load-on-demand: `--version`, `--help`, long-running daemons and runs without `STITCHKIT_STEPS`
  // never pay the import cost of `stitchkit/cli`.
  const { runWithCliStep } = await loadOnDemand(() => import('./steps.ts'))();
  return runWithCliStep(argv, (record) => dispatch(argv, cmd, json, record));
}

// StitchKit starts this program again for a process of its own; that one never reads the command line.
// `process.exitCode`, NOT `process.exit()`: the latter ends the process at once and does not let an
// asynchronous write into a pipe drain — which is how the tail of a large output is lost.
if (!bootstrapPackageProcess()) process.exitCode = await main();
