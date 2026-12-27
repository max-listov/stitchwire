/**
 * The halves of the wire as services of this machine: which ones stand, and the one a half gets.
 *
 * Only the installed program does this. A service runs that program under other names, and a runtime
 * that Bun runs, from npm or a checkout, has no file to give a name to.
 */

import { existsSync, realpathSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import { processEnv } from '../../../local-client/src/env.ts';
import { agentSocketPath } from '../cli/door.ts';
import { paths } from '../config/paths.ts';
import { loadEffectiveBrokerConfig } from '../config/settings.ts';
import { createBrokerService } from '../macos/broker-service.ts';
import { createNodeService, serviceConfig } from '../macos/service.ts';
import { RELEASE_VERSION } from '../release-version.ts';
import {
  createSystemdHalf,
  hasSystemd,
  newUnit,
  standingUnits,
} from '../systemd/service.ts';
import { agentReading, brokerReading, type Half, type HalfRole } from './half.ts';
import type { StandingHalf } from './settle.ts';

/** The installed command, by the name that stays when its version changes. */
const COMMAND = join(homedir(), '.local/bin/stitchwire');

/** Refuses unless this process runs from the installed program: a service gets its file. */
export function assertInstalledProgram(): void {
  if (!Bun.isStandaloneExecutable)
    throw new Error(
      'a service needs the installed program: get it with install.sh of a release',
    );
  const program = realpathSync(process.execPath);
  if (!existsSync(COMMAND) || realpathSync(COMMAND) !== program)
    throw new Error(
      `a service runs the installed program, ${COMMAND}, and this is ${program}`,
    );
}

const linuxOptions = { program: COMMAND, version: RELEASE_VERSION };

const macosNode = () =>
  createNodeService({
    ...{
      command: COMMAND,
      release: dirname(realpathSync(process.execPath)),
      version: RELEASE_VERSION,
    },
    read: agentReading(agentSocketPath),
    ...(processEnv.STITCHWIRE_STATE_DIR && { stateDir: paths.stateDir }),
  });

const macosBroker = () =>
  createBrokerService({
    release: dirname(realpathSync(process.execPath)),
    version: RELEASE_VERSION,
    config: paths.brokerConfig,
    stateDir: paths.stateDir,
    read: brokerReading(loadEffectiveBrokerConfig),
  });

/**
 * The services of this installation that stand on this machine, a broker before the node beside it.
 * Where none stands it does not matter how the command was started: an installer settles that too.
 */
export async function standing(): Promise<StandingHalf[]> {
  if (process.platform === 'darwin') {
    const found: StandingHalf[] = [];
    for (const half of [macosBroker(), await macosNode()]) {
      const { installed, running, unfinished, lastExit } = await half.status();
      // launchd says why a job ended only while it holds the job: one its owner stopped has no reason.
      if (installed)
        found.push({ half, isWanted: running || unfinished || lastExit !== null });
    }
    if (found.length > 0) assertInstalledProgram();
    return found;
  }
  if (!hasSystemd()) return [];
  const units = await standingUnits(linuxOptions);
  if (units.length > 0) assertInstalledProgram();
  return units.map(({ described, isWanted }) => ({
    half: createSystemdHalf(described, linuxOptions),
    isWanted,
  }));
}

/** The service of a half as `install` leaves it: the one that stands, or a new one. */
export async function halfToInstall(role: HalfRole): Promise<Half> {
  const config = role === 'agent' ? paths.nodeConfig : paths.brokerConfig;
  if (!existsSync(config))
    throw new Error(
      `there is no ${config}: write it with \`stitchwire init ${role === 'agent' ? 'node' : role}\``,
    );
  if (process.platform === 'darwin') {
    if (role === 'broker') return macosBroker();
    // The launcher is signed for one configuration file, or a launchd job of anybody could send the
    // agent, with the rights of the app, wherever another file says.
    if (config !== serviceConfig())
      throw new Error(
        `the macOS service reads ${serviceConfig()} and no other configuration, not ${config}: move the file there and run this without STITCHWIRE_CONFIG_DIR`,
      );
    return macosNode();
  }
  const found = (await standing()).find(({ half }) => half.role === role);
  if (found) return found.half;
  const scope = process.geteuid?.() === 0 ? 'system' : 'user';
  const { stateDir } = paths;
  return createSystemdHalf(newUnit(role, { scope, config, stateDir }), linuxOptions);
}
