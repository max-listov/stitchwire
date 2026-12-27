/**
 * The node as a macOS service: the agent under launchd as `stitchwire-service`, a copy of the installed
 * program under a name of its own, started through a small signed app that gives it a name, an icon and
 * the Local Network permission. The app's launcher, `stitchwire-launcher`, starts nothing that another
 * team signed, and the program only as the agent.
 *
 * StitchWire has no window, so the app stands in `~/.local/libexec` and not where a person looks for
 * programs. Placing it, moving a service from an earlier place and going back when the moved one does
 * not answer are StitchKit's (`createMacosService`); what StitchWire decides is here: which program the
 * service runs, what counts as its answer, and when the machine is left as it is.
 */

import { existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { programFolders } from 'stitchkit/program';
import { readLaunchdPlist } from 'stitchkit/service-host';
import {
  createDefaultMacosCommandRunner,
  createMacosService,
  installMacosApp,
  installMacosProgram,
  MacosAppError,
  type MacosCommandRunner,
  type MacosService,
  type MacosServiceOptions,
} from 'stitchkit/service-host/macos';
import { z } from 'zod';
import {
  defaultNodeConfigPath,
  defaultStateDir,
} from '../../../local-client/src/paths.ts';
import { ensureStateDir } from '../config/io.ts';
import { bunPlaces, SERVICE_BUN, serviceBun } from '../service/bun.ts';
import {
  type Half,
  type HalfReading,
  type ReadHalf,
  readingNow,
  readyAs,
} from '../service/half.ts';
import {
  BUN_TEAM_ID,
  PROCESS_PRODUCT,
  SERVICE_NAMES,
  SERVICE_STATE_DIR,
  type ServiceNames,
} from './identity.ts';
import { releaseSignature } from './signature.ts';

/** A Mac busy with an upgrade of several tools still starts the agent well inside this. */
const READY_TIMEOUT_MS = 60_000;

/** The service of this account is not this installation's to change. Nothing is changed. */
export class ServiceObstacle extends Error {
  constructor(
    readonly reason: 'foreign-home' | 'foreign-service' | 'runs-elsewhere',
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}

export type NodeServiceOptions = {
  /** The installed command, by the name that stays: an account has one service, and one owner. */
  command: string;
  /** The folder with the program of this release and the signed app beside it. */
  release: string;
  /** The release it is. */
  version: string;
  /** Asks the agent behind the door of this account. */
  read: ReadHalf;
  /** Default: where the service that stands keeps its state, else the usual place. */
  stateDir?: string;
  /** Default: the service of this account; a trial beside it has names of its own. */
  names?: ServiceNames;
  home?: string;
  readyTimeoutMs?: number;
  adapter?: MacosServiceOptions['adapter'];
  runner?: MacosCommandRunner;
};

const DefinitionSchema = z.object({
  ProgramArguments: z.array(z.string()),
  EnvironmentVariables: z.record(z.string(), z.string()).default({}),
});

/** The one node configuration the service reads: the launcher in the signed app names it. */
export const serviceConfig = (home?: string): string =>
  defaultNodeConfigPath({ ...(home !== undefined && { homeDir: home }), env: {} });

export async function createNodeService(options: NodeServiceOptions): Promise<Half> {
  const { command, release, version, read, home = homedir() } = options;
  const { names = SERVICE_NAMES, readyTimeoutMs = READY_TIMEOUT_MS } = options;
  const runner = options.runner ?? createDefaultMacosCommandRunner();
  const { adapter } = options;
  const signature = releaseSignature(release, names, runner);
  const folders = programFolders({ name: PROCESS_PRODUCT, kind: 'user', root: home });
  const program = join(
    folders.libexec,
    `${names.label}.programs`,
    `${PROCESS_PRODUCT}-service`,
  );

  const plistPath = join(home, 'Library/LaunchAgents', `${names.label}.plist`);
  const standing = existsSync(plistPath)
    ? DefinitionSchema.parse(
        await readLaunchdPlist({ path: plistPath, ...(adapter && { adapter }) }),
      )
    : null;
  /** The Bun a release up to 0.67 ran the agent with: its commands found that one. */
  const earlierBun = standing?.ProgramArguments.find((word) => word.endsWith('/bun'));
  const keptState = standing?.EnvironmentVariables[SERVICE_STATE_DIR];
  const usualState = defaultStateDir({ homeDir: home, env: {} });
  const stateDir = options.stateDir ?? keptState ?? usualState;
  let before: HalfReading | null = null;

  /** Whether the app and the program that are installed are the ones of this release. */
  async function isThisRelease(): Promise<boolean> {
    const { path: app } = await service.app();
    return signature.isInstalledAs([
      [signature.app, app, names.bundleId],
      [signature.program, program, names.programId],
    ]);
  }

  const service: MacosService = createMacosService({
    label: names.label,
    bundle: {
      name: names.app,
      identifier: names.bundleId,
      teamIdentifier: signature.teamIdentifier,
      install: async (bundlePath) =>
        installMacosApp({
          ...{ source: signature.app, bundlePath, bundleIdentifier: names.bundleId },
          teamIdentifier: await signature.teamIdentifier(),
          // launchd owns the running launcher and starts it again after the replacement.
          running: 'leave',
          runner,
        }),
    },
    processes: { product: PROCESS_PRODUCT },
    program: {
      args: ['agent', '--config', serviceConfig(home)],
      install: async (path) =>
        installMacosProgram({
          ...{ source: signature.program, path, identifier: names.programId, runner },
          teamIdentifier: await signature.teamIdentifier(),
        }),
    },
    // Releases up to 0.67 ran the agent through the Bun of the machine.
    movedFrom: [
      ...new Set([...bunPlaces(home), ...(earlierBun ? [earlierBun] : [])]),
    ].map((path) => ({ path, teamIdentifier: BUN_TEAM_ID })),
    environment: {
      ...serviceBun(home, standing?.EnvironmentVariables[SERVICE_BUN] ?? earlierBun),
      ...(stateDir !== usualState && { [SERVICE_STATE_DIR]: stateDir }),
    },
    // Without it launchd holds the agent back on a busy Mac: calls wait for seconds and the brokers
    // take the silent node for a lost one.
    processType: 'Interactive',
    // The agent runs commands for its callers: what those write stays with this account.
    umask: '0077',
    logPath: join(stateDir, 'agent.log'),
    readyTimeoutMs,
    ready: readyAs(version, read, () => before?.connected === true),
    homeDirectory: home,
    // Named only when it is given: with one of its own StitchKit also checks whose home this is.
    ...(adapter && { adapter }),
    runner,
  });

  const foreignService = (runs: string, cause?: unknown) =>
    new ServiceObstacle(
      'foreign-service',
      `${names.label} already runs ${runs}: remove that job from launchd, then run \`stitchwire service install\``,
      { cause },
    );

  /** What a call of the service refuses because of who stands there; any other failure is one. */
  async function own<T>(call: () => Promise<T>): Promise<T> {
    try {
      return await call();
    } catch (error) {
      if (error instanceof MacosAppError && error.code === 'FOREIGN_HOME')
        throw new ServiceObstacle(
          'foreign-home',
          `${home} is not the home directory of this account, and launchd keeps one list of services for the account`,
          { cause: error },
        );
      if (error instanceof MacosAppError && error.code === 'FOREIGN_OWNER')
        throw foreignService(error.owner ?? 'another program', error);
      throw error;
    }
  }

  /**
   * The runtime file a job of a release up to 0.67 runs, when it is another one than ours. An account
   * has one job of this label, so an installation in another place must not take it over. A job of this
   * release needs no such question: only the command in its one place installs it.
   */
  function assertOwnRuntime(): void {
    const args = standing?.ProgramArguments ?? [];
    const at = args.indexOf('agent');
    const ran = at > 0 ? args[at - 1] : args.at(0);
    const isOwn = ran === undefined || ran === command || ran === program;
    if (!isOwn) throw foreignService(ran);
  }

  return {
    ...{ name: names.label, role: 'agent' as const, read, program },
    async status() {
      const status = await own(service.status);
      assertOwnRuntime();
      const { installed, running, pid, lastExit, unfinished, movePending, logPath } =
        status;
      return {
        ...{ installed, running, pid, lastExit, unfinished, log: logPath },
        remark: movePending
          ? 'it runs from an earlier place: `stitchwire service install` moves it'
          : installed && !(await service.app()).registered
            ? 'macOS does not know its app: `stitchwire service install` registers it'
            : null,
      };
    },
    isCurrent: async () => (await own(service.isCurrent)) && (await isThisRelease()),
    async install({ keepStopped = false } = {}) {
      const { running } = await own(service.status);
      assertOwnRuntime();
      before = await readingNow(read);
      // One that stays stopped takes no door from the agent somebody runs in a terminal meanwhile.
      if (!running && before !== null && !keepStopped)
        throw new ServiceObstacle(
          'runs-elsewhere',
          `an agent already runs on this machine and ${names.label} is not what runs it: stop it, then run \`stitchwire service install\``,
        );
      ensureStateDir(join(stateDir, 'agent.log'));
      const { action, pid } = await own(() => service.install({ keepStopped }));
      return { action, pid };
    },
    owns: (pid) => own(() => service.owns(pid)),
    uninstall: () => own(() => service.uninstall({ app: 'remove' })),
  };
}
