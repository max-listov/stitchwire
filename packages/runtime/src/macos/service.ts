/**
 * The node as a macOS service: `stitchwire agent` under launchd, started through a small signed app
 * that gives it a name, an icon and the Local Network permission.
 *
 * StitchWire has no window, so the app stands in `~/.local/libexec` and not where a person looks for
 * programs. Placing it, moving a service from an earlier place and going back when the moved one does
 * not answer are StitchKit's (`createMacosService`); what StitchWire decides is here: which program the
 * service runs, what counts as its answer, and when the machine is left as it is.
 */

import { existsSync, realpathSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import {
  CODESIGN_PATH,
  createDefaultMacosCommandRunner,
  createMacosService,
  inspectMacosApp,
  installMacosApp,
  MacosAppError,
  type MacosCommandRunner,
  type MacosService,
  type MacosServiceOptions,
  type MacosServiceStatus,
  macosServiceAppPath,
  verifySignedBundle,
} from 'stitchkit/service-host/macos';
import { z } from 'zod';
import { ensureStateDir } from '../config/io.ts';
import {
  BUN_TEAM_ID,
  SERVICE_APP_NAME,
  SERVICE_BUNDLE_ID,
  SERVICE_LABEL,
} from './identity.ts';

/** How often a starting agent is asked again; its door opens within a second or two. */
const DOOR_PAUSE_MS = 200;
/** A Mac busy with an upgrade of several tools still starts the agent well inside this. */
const READY_TIMEOUT_MS = 60_000;

/** Why the service is not put on this machine. Nothing is changed for any of them. */
export type ServiceObstacle = {
  reason: 'foreign-home' | 'foreign-service' | 'runs-elsewhere' | 'untrusted-bun';
  /** For a person: what stands in the way and what to do about it. */
  detail: string;
};

export type NodeServiceOptions = {
  /** The installed runtime file the service runs. */
  runtime: string;
  /** The Bun that runs it. */
  bun: string;
  config: string;
  stateDir: string;
  /** Directories the caller named in its environment: launchd starts the agent without it. */
  environment: Readonly<Record<string, string>>;
  /** The release `runtime` is, and the one a running agent states; null while none answers. */
  version: string;
  readDoor: (signal: AbortSignal) => Promise<string | null>;
  /** A signed app, as a release archive holds it. Without one the app that stands there stays. */
  source?: string;
  home?: string;
  readyTimeoutMs?: number;
  adapter?: MacosServiceOptions['adapter'];
  runner?: MacosCommandRunner;
};

export type NodeServiceStatus = {
  app: {
    path: string;
    /** Null when there is no app or its signature does not hold: either way one has to be placed. */
    version: string | null;
    /** macOS finds it by its identifier; otherwise the service has no name in its settings. */
    registered: boolean;
  };
  /** Null when an obstacle keeps the service from being asked about. */
  service: MacosServiceStatus | null;
  configured: boolean;
  obstacle: ServiceObstacle | null;
};

export type NodeServiceResult =
  | {
      state: 'running';
      action: 'installed' | 'updated' | 'unchanged';
      app: string;
      pid: number | null;
    }
  /** There is no node configuration yet: the app stands ready and nothing runs. */
  | { state: 'app-only'; app: string }
  | { state: 'refused'; obstacle: ServiceObstacle };

const PLUTIL_PATH = '/usr/bin/plutil';

const realPath = (path: string): string => (existsSync(path) ? realpathSync(path) : path);

const aborted = (signal: AbortSignal): Promise<never> =>
  new Promise((_, reject) => {
    if (signal.aborted) reject(signal.reason);
    else signal.addEventListener('abort', () => reject(signal.reason), { once: true });
  });

/**
 * The Bun to write into the service. A package manager keeps Bun in a directory named by its version
 * and leaves a link in a stable place: the running one is named by that link, or the service would
 * stop at the next upgrade of Bun.
 */
export function stableBun(
  execPath: string,
  candidates: readonly (string | null)[],
): string {
  const real = realpathSync(execPath);
  return (
    candidates.find(
      (path) => path !== null && existsSync(path) && realpathSync(path) === real,
    ) ?? execPath
  );
}

export function createNodeService(options: NodeServiceOptions) {
  const { runtime, bun, config, stateDir, version, readDoor, source } = options;
  const { home = homedir(), readyTimeoutMs = READY_TIMEOUT_MS } = options;
  const runner = options.runner ?? createDefaultMacosCommandRunner();
  const app = macosServiceAppPath({ name: SERVICE_APP_NAME, homeDirectory: home });
  /** The Bun a job of the earlier launchd template starts itself, without an app around it. */
  const templateBun = join(home, '.bun/bin/bun');
  /** Where releases up to 0.66 put the app, among the programs a person opens. */
  const earlierApp = join(home, 'Applications', `${SERVICE_APP_NAME}.app`);

  const signatureOf = (bundlePath: string) =>
    verifySignedBundle({
      bundlePath,
      expectedBundleId: SERVICE_BUNDLE_ID,
      // The app of a release before the hardened runtime was required still names its team.
      requireHardenedRuntime: false,
      runner,
    });

  /**
   * The team that tells the service's own app from a stranger's: of the app being installed, else of
   * the one that is. A release archive is authenticated by the release key before it gets here.
   */
  async function teamIdentifier(): Promise<string> {
    const known = [source, app, earlierApp].find(
      (path) => path !== undefined && existsSync(path),
    );
    if (known === undefined)
      throw new MacosAppError(
        'NOT_INSTALLED',
        `there is no app of the service at ${app}`,
      );
    return (await signatureOf(known)).teamIdentifier;
  }

  async function placeApp(bundlePath: string): Promise<{ state: string }> {
    if (source !== undefined)
      return installMacosApp({
        source,
        bundlePath,
        bundleIdentifier: SERVICE_BUNDLE_ID,
        teamIdentifier: await teamIdentifier(),
        // launchd owns the running launcher and starts it again after the replacement.
        running: 'leave',
        runner,
      });
    if (!existsSync(bundlePath))
      throw new MacosAppError(
        'NOT_INSTALLED',
        `there is no ${bundlePath}: run the release's install.sh, or name the signed app with --app`,
      );
    await signatureOf(bundlePath);
    return { state: 'current' };
  }

  const service: MacosService = createMacosService({
    label: SERVICE_LABEL,
    bundle: {
      name: SERVICE_APP_NAME,
      identifier: SERVICE_BUNDLE_ID,
      teamIdentifier,
      install: placeApp,
    },
    program: { path: bun, args: [runtime, 'agent', '--config', config] },
    movedFrom: [...new Set([bun, templateBun])].map((path) => ({
      path,
      teamIdentifier: BUN_TEAM_ID,
    })),
    environment: options.environment,
    // Without it launchd holds the agent back on a busy Mac: calls wait for seconds and the brokers
    // take the silent node for a lost one.
    processType: 'Interactive',
    // The agent runs commands for its callers: what those write stays with this account.
    umask: '0077',
    // Bun reads `bunfig.toml` and `.env` of the directory it starts in: the home directory may hold
    // either for other work, and neither is the agent's.
    workingDirectory: '/',
    logPath: join(stateDir, 'agent.log'),
    readyTimeoutMs,
    async ready(signal) {
      while (true) {
        const running = await readDoor(signal);
        if (running !== null) return running === version ? 'current' : 'outdated';
        await Promise.race([Bun.sleep(DOOR_PAUSE_MS), aborted(signal)]);
      }
    },
    homeDirectory: home,
    ...(options.adapter && { adapter: options.adapter }),
    runner,
  });

  const foreignService = (runs: string): ServiceObstacle => ({
    reason: 'foreign-service',
    detail: `${SERVICE_LABEL} already runs ${runs}: remove that job from launchd, then run \`stitchwire service install\``,
  });

  /** What a call of the service refuses because of who stands there; any other failure is one. */
  function obstacleOf(error: unknown): ServiceObstacle {
    if (error instanceof MacosAppError && error.code === 'FOREIGN_HOME')
      return {
        reason: 'foreign-home',
        detail: `${home} is not the home directory of this account, and launchd keeps one list of services for the account`,
      };
    if (error instanceof MacosAppError && error.code === 'FOREIGN_OWNER')
      return foreignService(error.owner ?? 'another program');
    throw error;
  }

  /**
   * The runtime file the job runs when it is another one than ours. An account has one job of this
   * label, so an installation under a second prefix, a trial for one, must not take it over.
   */
  async function otherRuntime(plistPath: string): Promise<string | null> {
    const { exitCode, stdout, stderr } = await runner.runCommand(PLUTIL_PATH, [
      '-extract',
      'ProgramArguments',
      'json',
      '-o',
      '-',
      plistPath,
    ]);
    if (exitCode !== 0)
      throw new Error(
        `cannot read what ${plistPath} runs: ${stderr.trim() || stdout.trim()}`,
      );
    const args = z.array(z.string()).parse(JSON.parse(stdout));
    const at = args.indexOf('agent');
    const ran = at > 0 ? args[at - 1] : args.at(0);
    return ran === undefined || realPath(ran) === realPath(runtime) ? null : ran;
  }

  /** The launcher checks this itself and ends the agent; asked first, the machine stays as it is. */
  async function trustsBun(): Promise<boolean> {
    const requirement = `=anchor apple generic and certificate leaf[subject.OU] = "${BUN_TEAM_ID}"`;
    const { exitCode } = await runner.runCommand(CODESIGN_PATH, [
      '--verify',
      '-R',
      requirement,
      bun,
    ]);
    return exitCode === 0;
  }

  async function inspect(): Promise<{
    service: MacosServiceStatus | null;
    obstacle: ServiceObstacle | null;
  }> {
    let current: MacosServiceStatus;
    try {
      current = await service.status();
    } catch (error) {
      return { service: null, obstacle: obstacleOf(error) };
    }
    const other = current.installed ? await otherRuntime(current.plistPath) : null;
    if (other !== null) return { service: current, obstacle: foreignService(other) };
    if (!(await trustsBun()))
      return {
        service: current,
        obstacle: {
          reason: 'untrusted-bun',
          detail: `${bun} is not signed by the authors of Bun, so the app of the service would not start it: install Bun from https://bun.sh`,
        },
      };
    if (
      !current.running &&
      (await readDoor(AbortSignal.timeout(readyTimeoutMs))) !== null
    )
      return {
        service: current,
        obstacle: {
          reason: 'runs-elsewhere',
          detail: `an agent already runs on this machine and ${SERVICE_LABEL} is not what runs it: stop it, then run \`stitchwire service install\``,
        },
      };
    return { service: current, obstacle: null };
  }

  /** The version of an app whose signature holds. */
  async function standingVersion(): Promise<string | null> {
    if (!existsSync(app)) return null;
    try {
      await signatureOf(app);
    } catch {
      return null;
    }
    const place = { bundlePath: app, bundleIdentifier: SERVICE_BUNDLE_ID, runner };
    return (await inspectMacosApp(place)).version;
  }

  const configured = () => existsSync(config);

  return {
    async status(): Promise<NodeServiceStatus> {
      const { service: current, obstacle } = await inspect();
      const appVersion = await standingVersion();
      return {
        app: {
          path: app,
          version: appVersion,
          registered: appVersion !== null && (await service.app()).registered,
        },
        service: current,
        configured: configured(),
        obstacle,
      };
    },

    async install(): Promise<NodeServiceResult> {
      const { obstacle } = await inspect();
      if (obstacle !== null) return { state: 'refused', obstacle };
      if (!configured()) {
        await placeApp(app);
        return { state: 'app-only', app };
      }
      ensureStateDir(join(stateDir, 'agent.log'));
      try {
        const { action, pid } = await service.install();
        return { state: 'running', action, app, pid };
      } catch (error) {
        // The team of the app being installed is known only now, and may not be the standing one's.
        return { state: 'refused', obstacle: obstacleOf(error) };
      }
    },

    /** Stops and removes the service and its app; configuration, state and log stay. */
    uninstall: (): Promise<boolean> => service.uninstall({ app: 'remove' }),
  };
}
