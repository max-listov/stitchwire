/**
 * The broker as a macOS service, for people whose machines are all Macs. It is a file of its own under
 * launchd, `stitchwire-broker`, without the app of the agent: it only answers, so it needs no right to
 * the local network, and it starts no program of anybody.
 */

import { rmSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import { programFolders } from 'stitchkit/program';
import {
  createDefaultMacosCommandRunner,
  createMacosService,
  installMacosProgram,
  type MacosCommandRunner,
  type MacosServiceOptions,
} from 'stitchkit/service-host/macos';
import { ensureStateDir } from '../config/io.ts';
import { type Half, type ReadHalf, readyAs } from '../service/half.ts';
import {
  PROCESS_PRODUCT,
  SERVICE_NAMES,
  SERVICE_STATE_DIR,
  type ServiceNames,
} from './identity.ts';
import { releaseSignature } from './signature.ts';

const READY_TIMEOUT_MS = 60_000;

export type BrokerServiceOptions = {
  /** The folder with the program of this release and the signed app beside it. */
  release: string;
  version: string;
  config: string;
  stateDir: string;
  read: ReadHalf;
  names?: ServiceNames;
  home?: string;
  readyTimeoutMs?: number;
  adapter?: MacosServiceOptions['adapter'];
  runner?: MacosCommandRunner;
};

export function createBrokerService(options: BrokerServiceOptions): Half {
  const { release, version, config, stateDir, read, home = homedir() } = options;
  const { names = SERVICE_NAMES, readyTimeoutMs = READY_TIMEOUT_MS } = options;
  const runner = options.runner ?? createDefaultMacosCommandRunner();
  const signature = releaseSignature(release, names, runner);
  const label = names.brokerLabel;
  const folders = programFolders({ name: PROCESS_PRODUCT, kind: 'user', root: home });
  // A person sees a process by the name of its file.
  const program = join(folders.libexec, `${label}.programs`, `${PROCESS_PRODUCT}-broker`);
  const logPath = join(stateDir, 'broker.log');
  const service = createMacosService({
    label,
    program: {
      path: program,
      args: ['broker', '--config', config],
      install: async () =>
        installMacosProgram({
          source: signature.program,
          path: program,
          identifier: names.programId,
          teamIdentifier: await signature.teamIdentifier(),
          runner,
        }),
    },
    associatedApp: names.bundleId,
    environment: { [SERVICE_STATE_DIR]: stateDir },
    // Every call of every machine waits for it.
    processType: 'Interactive',
    // The audit says who called whom.
    umask: '0077',
    workingDirectory: '/',
    logPath,
    readyTimeoutMs,
    ready: readyAs(version, read, () => false),
    homeDirectory: home,
    ...(options.adapter && { adapter: options.adapter }),
    runner,
  });
  return {
    ...{ name: label, role: 'broker', read, program },
    async status() {
      const { installed, running, pid, lastExit, unfinished } = await service.status();
      return {
        ...{ installed, running, pid, lastExit, unfinished, log: logPath },
        remark: null,
      };
    },
    isCurrent: async () =>
      (await service.isCurrent()) &&
      (await signature.isInstalledAs([[signature.program, program, names.programId]])),
    async install({ keepStopped = false } = {}) {
      ensureStateDir(logPath);
      const { action, pid } = await service.install({ keepStopped });
      return { action, pid };
    },
    owns: (pid) => service.owns(pid),
    async uninstall() {
      const removed = await service.uninstall();
      // The file is ours, so the service leaves it; without the service nobody needs it.
      rmSync(dirname(program), { recursive: true, force: true });
      return removed;
    },
  };
}
