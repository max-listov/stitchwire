/**
 * The macOS service, as this installer deals with it: the installed runtime places its signed app,
 * moves it and restarts it (`stitchwire service`); here is what to ask it, the app out of the release
 * archive, and what to do when it says no.
 */

import { join } from 'node:path';
import { InstallerError, type InstallerLogger, ReleaseSetError } from './cli.ts';
import { type FileLookup, tryLstat } from './files.ts';
import { type ProcessRunner, throwIfAborted } from './process.ts';
import type { ReleaseSource } from './source.ts';

/** The launchd job `stitchwire service` keeps. */
export const MACOS_SERVICE_LABEL = 'com.stitchwire.agent';
const MACOS_APP_NAME = 'StitchWire Service.app';

const STATUS_TIMEOUT_MS = 30_000;
const TAR_EXTRACT_TIMEOUT_MS = 60_000;
/**
 * The command has its own deadlines: a start that is waited for, and the same again for the earlier
 * service when the new one does not answer. This one only ends a command that hangs.
 */
const CHANGE_TIMEOUT_MS = 300_000;

const field = (value: unknown, name: string): unknown =>
  typeof value === 'object' && value !== null ? Reflect.get(value, name) : undefined;

function parseJson(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

/** What has to be done about the service for this release. */
export type MacosServicePlan = {
  /** The app has to come from the release archive. */
  needsApp: boolean;
  needsInstall: boolean;
  /** A service was here before: one this run adds is taken away again when the upgrade fails. */
  existed: boolean;
  /** Why the service is left alone, for the person who reads the warnings. */
  leftAlone: string | null;
};

type RuntimeCall = {
  binary: string;
  bunExecPath: string;
  env: Record<string, string | undefined>;
  runner: ProcessRunner;
};

const lastLine = (text: string): string => text.trim().split('\n').at(-1) ?? '';

/** Ask the staged runtime about the service of the file it is going to replace. */
export async function planMacosService(
  params: RuntimeCall & { runtime: string; version: string; signal?: AbortSignal },
): Promise<MacosServicePlan> {
  const { binary, bunExecPath, env, runner, runtime, version, signal } = params;
  const asked = await runner(
    [
      ...[bunExecPath, '--no-install', binary],
      ...['service', 'status', '--runtime', runtime, '--json'],
    ],
    { timeoutMs: STATUS_TIMEOUT_MS, env, signal },
  );
  throwIfAborted(signal);
  const status = asked.exitCode === 0 ? parseJson(asked.stdout) : null;
  const app = field(status, 'app');
  const obstacle = field(status, 'obstacle');
  const untouched = { needsApp: false, needsInstall: false, existed: true };
  if (app === undefined || obstacle === undefined)
    return {
      ...untouched,
      leftAlone: `stitchwire ${version} did not say how its macOS service stands${asked.stderr.trim() === '' ? '' : `: ${lastLine(asked.stderr)}`}`,
    };
  if (obstacle !== null)
    return { ...untouched, leftAlone: String(field(obstacle, 'detail')) };
  const service = field(status, 'service');
  const existed = field(service, 'installed') === true;
  const needsApp = field(app, 'version') !== version;
  return {
    needsApp,
    needsInstall:
      needsApp ||
      field(app, 'registered') !== true ||
      (field(status, 'configured') === true &&
        (!existed || field(service, 'movePending') === true)),
    existed,
    leftAlone: null,
  };
}

/** Download the app of this release and unpack it; the runtime checks its signature before use. */
export async function stageMacosApp(params: {
  version: string;
  source: ReleaseSource;
  sums: ReadonlyMap<string, string>;
  tmpDir: string;
  logger: InstallerLogger;
  runner: ProcessRunner;
  fsOps: FileLookup & Pick<typeof import('node:fs'), 'mkdirSync'>;
  signal?: AbortSignal;
}): Promise<string> {
  const { version, source, sums, tmpDir, logger, runner, fsOps, signal } = params;
  const archiveName = `stitchwire-app-${version}.darwin.tar.gz`;
  const wanted = sums.get(archiveName);
  if (wanted === undefined)
    throw new ReleaseSetError(`SHA256SUMS does not list ${archiveName}`);
  const archive = join(tmpDir, archiveName);
  logger.say(`downloading ${archiveName}…`);
  const { sha256 } = await source.saveArtifact(archiveName, archive);
  if (sha256 !== wanted)
    throw new ReleaseSetError(
      `${archiveName} checksum mismatch (expected ${wanted}, got ${sha256}); existing installation untouched`,
    );
  // `.noindex` keeps Spotlight from offering the unpacked copy as an installed app.
  const unpacked = join(tmpDir, 'app.noindex');
  fsOps.mkdirSync(unpacked, { recursive: true, mode: 0o700 });
  const extracted = await runner(['tar', '-xzf', archive, '-C', unpacked], {
    timeoutMs: TAR_EXTRACT_TIMEOUT_MS,
    signal,
  });
  throwIfAborted(signal);
  if (extracted.exitCode !== 0 || extracted.timedOut)
    throw new InstallerError(`cannot extract ${archiveName}`);
  const app = join(unpacked, MACOS_APP_NAME);
  if (tryLstat(fsOps, app)?.isDirectory() !== true)
    throw new InstallerError(`${archiveName} does not contain ${MACOS_APP_NAME}`);
  return app;
}

/**
 * Place the app and the service, or update them. Answers `running` once the agent answered with this
 * release, `app-only` without a node configuration, and the reason when the service was left alone.
 * It is not interrupted with this installer: the command finishes a move or undoes it.
 */
export async function installMacosService(
  params: RuntimeCall & { app: string | null },
): Promise<{ state: 'running' | 'app-only' } | { state: 'refused'; detail: string }> {
  const { binary, bunExecPath, env, runner, app } = params;
  const ran = await runner(
    [
      ...[bunExecPath, '--no-install', binary, 'service', 'install', '--json'],
      ...(app === null ? [] : ['--app', app]),
    ],
    { timeoutMs: CHANGE_TIMEOUT_MS, env },
  );
  const result = parseJson(ran.stdout);
  const state = field(result, 'state');
  if (state === 'refused')
    return { state, detail: String(field(field(result, 'obstacle'), 'detail')) };
  if (ran.exitCode === 0 && (state === 'running' || state === 'app-only'))
    return { state };
  throw new InstallerError(
    `the macOS service was not installed: ${lastLine(ran.stderr) || `exit ${ran.exitCode}`}`,
  );
}

/** Take away a service this run added; the reason of the failed upgrade is reported, not this one. */
export async function removeMacosService(params: RuntimeCall): Promise<boolean> {
  const { binary, bunExecPath, env, runner } = params;
  const removed = await runner(
    [bunExecPath, '--no-install', binary, 'service', 'uninstall', '--json'],
    { timeoutMs: CHANGE_TIMEOUT_MS, env },
  );
  return removed.exitCode === 0;
}
