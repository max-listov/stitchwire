import { writeSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { type Brief, readBrief, refuseAboveCeiling } from './brief.ts';
import {
  buildJsonSummary,
  type CliOptions,
  compareVersions,
  createLogger,
  InstallerAbortError,
  InstallerError,
  type InstallerLogger,
  isDirInPath,
  type OutputStreams,
  parseCliArgs,
  RefusalError,
  ReleaseSetError,
  type ResolvedEnv,
  resolveEnvironment,
  USAGE_TEXT,
} from './cli.ts';
import { processEnv } from './env.ts';
import { tryStat } from './files.ts';
import {
  checkDestSlots,
  defaultFsOps,
  type FsOps,
  type InstallTarget,
  inspectRegularFile,
  verifyInstalledFiles,
  writeExclusiveCopy,
} from './install.ts';
import { acquireInstallLock } from './lock.ts';
import {
  installMacosService,
  MACOS_SERVICE_LABEL,
  type MacosServicePlan,
  planMacosService,
  removeMacosService,
  stageMacosApp,
} from './macos-service.ts';
import { performPhase2Swap } from './phase2.ts';
import {
  type ProcessRunner,
  probeExistingVersion,
  runProcess,
  throwIfAborted,
  verifyStagedBinaryVersion,
} from './process.ts';
import {
  confirmServices,
  findServices,
  restartService,
  type SupervisedService,
} from './services.ts';
import { folderSource, networkSource, type ReleaseSource } from './source.ts';
import { InstallTransaction } from './transaction.ts';
import { loadCustomCa, resolveReleaseBase, type TransportOptions } from './transport.ts';
import {
  fetchAndVerifyRelease,
  loadExternalPublicKey,
  parseEmbeddedEd25519Key,
  validateEmbeddedPublicKey,
} from './verify.ts';

export const EMBEDDED_PUBLIC_KEY_ENV = 'STITCHWIRE_RELEASE_PUBLIC_KEY';

export type InstallDeps = {
  fsOps?: FsOps;
  runner?: ProcessRunner;
  transport?: Omit<TransportOptions, 'caPem' | 'signal'>;
  bunExecPath?: string;
  tempBaseDir?: string;
  /** How long restarted services may take to prove the upgrade. */
  confirmDeadlineMs?: number;
};

export type MainOptions = {
  platform?: string;
  arch?: string;
  streams?: OutputStreams;
  deps?: InstallDeps;
  signal?: AbortSignal;
  attachProcessSignals?: boolean;
};

function defaultStreams(): OutputStreams {
  return {
    writeStdout(text: string): void {
      writeSync(1, text);
    },
    writeStderr(text: string): void {
      writeSync(2, text);
    },
  };
}

function signalExitCodeFromReason(reason: unknown): number | null {
  const text =
    reason instanceof Error ? reason.message : typeof reason === 'string' ? reason : '';
  if (text === 'SIGINT') return 130;
  if (text === 'SIGTERM') return 143;
  return null;
}

function releaseSource(params: {
  cli: CliOptions;
  resolved: ResolvedEnv;
  transport?: InstallDeps['transport'];
  signal?: AbortSignal;
}): ReleaseSource {
  const { cli, resolved, transport, signal } = params;
  if (cli.fromFolder !== null) return folderSource(cli.fromFolder, signal);
  const baseUrl = resolveReleaseBase({
    releaseBase: resolved.releaseBase,
    repo: resolved.repo,
    pinnedVersion: cli.version,
  });
  return networkSource(baseUrl, {
    ...transport,
    caPem: loadCustomCa(resolved.curlCaBundle),
    signal,
  });
}

async function runInstall(params: {
  cli: CliOptions;
  resolved: ResolvedEnv;
  embeddedPublicKey: string;
  logger: InstallerLogger;
  tx: InstallTransaction;
  /** Services restarted onto the new files so far, for the caller to restart again after a rollback. */
  restarted: SupervisedService[];
  signal?: AbortSignal;
  deps?: InstallDeps;
}): Promise<void> {
  const { cli, resolved, embeddedPublicKey, logger, tx, restarted, signal, deps } =
    params;
  const fsOps = deps?.fsOps ?? defaultFsOps;
  const runner = deps?.runner ?? runProcess;
  const bunExecPath = deps?.bunExecPath ?? process.execPath;

  const source = releaseSource({ cli, resolved, transport: deps?.transport, signal });

  const verificationKey =
    cli.pubkeyFile !== null
      ? loadExternalPublicKey(cli.pubkeyFile)
      : parseEmbeddedEd25519Key(embeddedPublicKey);

  const binDest = join(resolved.binDir, 'stitchwire');
  const previousVersion = await probeExistingVersion({
    binDest,
    bunExecPath,
    lstat: fsOps.lstatSync,
    access: fsOps.accessSync,
    runner,
    signal,
  });

  tx.tmpDir = fsOps.mkdtempSync(
    join(deps?.tempBaseDir ?? tmpdir(), 'stitchwire-install-'),
  );
  const { version, candidateFile, minBunVersion, sums } = await fetchAndVerifyRelease({
    source,
    pinnedVersion: cli.version,
    verificationKey,
    logger,
  });
  if (previousVersion !== null && (compareVersions(version, previousVersion) ?? 0) < 0) {
    throw new RefusalError(
      `${previousVersion} is installed and is newer than ${version}; not downgrading`,
    );
  }

  if (minBunVersion !== null && Bun.semver.order(Bun.version, minBunVersion) < 0) {
    throw new RefusalError(
      `stitchwire ${version} needs Bun ${minBunVersion} or newer, and this is Bun ${Bun.version} (${bunExecPath})`,
    );
  }

  const rawTargets: Array<Omit<InstallTarget, 'wantSha'>> = [
    {
      remote: candidateFile,
      staged: join(tx.tmpDir, 'install', 'bin', 'stitchwire'),
      dest: binDest,
      mode: 0o755,
      executable: true,
    },
  ];
  if (resolved.platform === 'darwin') {
    rawTargets.push({
      remote: `${candidateFile}.darwin-${resolved.arch}.node`,
      staged: join(tx.tmpDir, 'install', 'native', `darwin-${resolved.arch}.node`),
      dest: join(resolved.nativeDir, `darwin-${resolved.arch}.node`),
      mode: 0o644,
      executable: false,
    });
  }

  const destPaths = rawTargets.map((item) => item.dest);
  tx.targets = destPaths.map((dest) => ({
    dest,
    installPath: `${dest}.install.${tx.suffix}`,
    prevPath: `${dest}.prev.${tx.suffix}`,
  }));

  checkDestSlots(destPaths, fsOps);

  // Phase 1: download and verify every changed file; nothing installed is touched yet.
  const targets: InstallTarget[] = [];
  const pendingIndices: number[] = [];
  for (let i = 0; i < rawTargets.length; i += 1) {
    const spec = rawTargets[i];
    if (spec === undefined) continue;
    const wantSha = sums.get(spec.remote);
    if (wantSha === undefined)
      throw new ReleaseSetError(`SHA256SUMS does not list ${spec.remote}`);
    const target: InstallTarget = { ...spec, wantSha };
    targets.push(target);
    fsOps.mkdirSync(dirname(target.staged), { recursive: true, mode: 0o700 });

    const existing = inspectRegularFile(target.dest, fsOps);
    if (
      existing !== null &&
      existing.mode === target.mode &&
      existing.sha256 === wantSha
    ) {
      logger.say(`${target.dest}: already ${version} (unchanged)`);
      writeExclusiveCopy(target.dest, target.staged, 0o600, fsOps);
      continue;
    }
    logger.say(`downloading ${target.remote}…`);
    const downloaded = await source.saveArtifact(target.remote, target.staged);
    if (downloaded.sha256 !== wantSha) {
      throw new ReleaseSetError(
        `${target.remote} checksum mismatch (expected ${wantSha}, got ${downloaded.sha256}); existing installation untouched`,
      );
    }
    pendingIndices.push(i);
  }

  const binTarget = targets[0];
  if (binTarget === undefined)
    throw new InstallerError('missing runtime installation target');
  await verifyStagedBinaryVersion({
    stagedBinPath: binTarget.staged,
    expectedVersion: version,
    bunExecPath,
    runner,
    signal,
  });

  const configured =
    resolved.configDir.length > 0 &&
    (tryStat(fsOps, join(resolved.configDir, 'node.json'))?.isFile() === true ||
      tryStat(fsOps, join(resolved.configDir, 'broker.json'))?.isFile() === true);
  const callOf = (binary: string) => ({
    binary,
    bunExecPath,
    env: {
      ...processEnv,
      STITCHWIRE_CONFIG_DIR: resolved.configDir,
      ...(resolved.home === '' ? {} : { HOME: resolved.home }),
    },
    runner,
  });
  const askBrief = (binary: string): Promise<Brief | null> =>
    readBrief({ ...callOf(binary), signal });

  let macos: MacosServicePlan | null = null;
  let app: string | null = null;
  if (resolved.platform === 'darwin') {
    macos = await planMacosService({
      ...callOf(binTarget.staged),
      runtime: binDest,
      version,
      signal,
    });
    if (macos.needsApp)
      app = await stageMacosApp({
        version,
        source,
        sums,
        tmpDir: tx.tmpDir,
        logger,
        runner,
        fsOps,
        signal,
      });
  }
  const ownsService = macos?.needsInstall === true;
  const changed = pendingIndices.length > 0 || ownsService;

  // Another release is about to run here: the node's brokers bound it, and its services pick it up.
  let before: Brief | null = null;
  let services: SupervisedService[] = [];
  let ownService: SupervisedService | undefined;
  const warnings: string[] = [];
  if (macos !== null && macos.leftAlone !== null) warnings.push(macos.leftAlone);
  if (changed && (previousVersion !== version || ownsService)) {
    if (configured && previousVersion !== version) {
      before = await askBrief(binTarget.staged);
      refuseAboveCeiling(before, version);
    }
    // Asked even when no previous version is known: a service may run this path through a symlink.
    const found = await findServices({
      platform: resolved.platform,
      runtime: binDest,
      runner,
      signal,
    });
    ownService = ownsService
      ? found.find((service) => service.name === MACOS_SERVICE_LABEL)
      : undefined;
    // The same release under a service that already runs it needs no restart of the others.
    services =
      previousVersion === version
        ? found.filter((service) => service === ownService)
        : found;
  }
  /** The runtime said that its own service runs this release: nothing else has to confirm it. */
  let ownServiceRuns = false;
  /** The runtime moves, updates and restarts its own service, and waits until it answers. */
  const changeOwnService = async (): Promise<void> => {
    logger.say('installing the macOS service…');
    if (ownService !== undefined) restarted.push(ownService);
    const result = await installMacosService({ ...callOf(binDest), app });
    throwIfAborted(signal);
    if (result.state === 'refused') {
      warnings.push(result.detail);
      if (ownService !== undefined) await restartService(ownService, runner, signal);
    } else if (result.state === 'app-only')
      logger.say(
        'the macOS service starts once this node is configured: `stitchwire service install`',
      );
    else {
      ownServiceRuns = true;
      logger.say(`${MACOS_SERVICE_LABEL}: runs ${version}`);
    }
  };
  if (changed) {
    await performPhase2Swap({
      targets,
      pendingIndices,
      destPaths,
      tx,
      fsOps,
      async confirm() {
        for (const service of services) {
          if (service === ownService) continue;
          logger.say(`restarting ${service.name}…`);
          restarted.push(service);
          await restartService(service, runner, signal);
        }
        try {
          if (ownsService) await changeOwnService();
          if (services.length > 0 && before !== null)
            await confirmServices({
              services,
              before,
              version,
              read: () => askBrief(binDest),
              logger,
              signal,
              deadlineMs: deps?.confirmDeadlineMs,
            });
        } catch (error) {
          // Asked of the new runtime while it is still there: the previous one may not know the command.
          if (ownsService && macos?.existed === false)
            await removeMacosService(callOf(binDest));
          throw error;
        }
      },
      signal,
    });
  } else {
    verifyInstalledFiles(targets, fsOps);
    tx.commit();
  }

  for (const index of pendingIndices) {
    const target = targets[index];
    if (target !== undefined) {
      logger.say(`${target.dest}: installed ${version} (checksum matches SHA256SUMS)`);
    }
  }
  logger.say(`ready: stitchwire ${version} (${resolved.platform}-${resolved.arch})`);

  if (!isDirInPath(resolved.pathEnv, resolved.binDir))
    warnings.push(
      `add ${resolved.binDir} to your PATH to invoke \`stitchwire\` directly`,
    );
  for (const { role, running } of before?.daemons ?? [])
    if (running && !services.some((service) => service.role === role))
      warnings.push(
        `the running ${role} is no service this installer can restart: restart it to run ${version}`,
      );
  for (const service of services) {
    if (service === ownService && ownServiceRuns) continue;
    if (!before?.daemons.some((daemon) => daemon.role === service.role))
      warnings.push(
        `${service.name} restarted, but its configuration is not in ${resolved.configDir}: version not confirmed`,
      );
  }
  for (const warning of warnings) logger.say(`note: ${warning}`);
  if (cli.jsonMode) {
    logger.stdoutLine(
      JSON.stringify(
        buildJsonSummary({
          previousVersion,
          version,
          changed,
          binPath: binDest,
          configured,
          restarted: restarted.map((service) => service.name),
          warnings,
        }),
      ),
    );
  }
}

export async function runInstallerMain(
  argv: readonly string[],
  env: Record<string, string | undefined>,
  options: MainOptions = {},
): Promise<number> {
  const streams = options.streams ?? defaultStreams();
  const fsOps = options.deps?.fsOps ?? defaultFsOps;

  // Extract and immediately scrub the embedded public key so it never leaks to subprocesses.
  const rawEmbeddedKey = env[EMBEDDED_PUBLIC_KEY_ENV];
  delete env[EMBEDDED_PUBLIC_KEY_ENV];

  /** Exit status recorded on first SIGINT (130) or SIGTERM (143) so rollback preserves the signal code. */
  let interruptedExitCode: number | null = null;
  const shutdownController = new AbortController();

  const onExternalAbort = (): void => {
    const mapped = signalExitCodeFromReason(options.signal?.reason);
    if (mapped !== null && interruptedExitCode === null) interruptedExitCode = mapped;
    shutdownController.abort(options.signal?.reason);
  };
  if (options.signal !== undefined) {
    if (options.signal.aborted) onExternalAbort();
    else options.signal.addEventListener('abort', onExternalAbort, { once: true });
  }

  const onSigint = (): void => {
    if (interruptedExitCode === null) interruptedExitCode = 130;
    shutdownController.abort(new Error('SIGINT'));
  };
  const onSigterm = (): void => {
    if (interruptedExitCode === null) interruptedExitCode = 143;
    shutdownController.abort(new Error('SIGTERM'));
  };

  const attachSignals = options.attachProcessSignals ?? true;
  if (attachSignals) {
    process.on('SIGINT', onSigint);
    process.on('SIGTERM', onSigterm);
  }

  const tx = new InstallTransaction(fsOps);
  const tempBaseDir =
    options.deps?.tempBaseDir ??
    (env.TMPDIR && env.TMPDIR.length > 0 ? env.TMPDIR : undefined);
  let resolved: ResolvedEnv | null = null;
  let releaseLock: (() => void) | null = null;
  const restarted: SupervisedService[] = [];

  try {
    const embeddedPublicKey = validateEmbeddedPublicKey(rawEmbeddedKey);
    const cli = parseCliArgs(argv);
    if (cli.help) {
      streams.writeStdout(USAGE_TEXT);
      return 0;
    }

    resolved = resolveEnvironment(
      env,
      options.platform ?? process.platform,
      options.arch ?? process.arch,
    );
    releaseLock = acquireInstallLock(resolved.prefix, tx.suffix);
    await runInstall({
      cli,
      resolved,
      embeddedPublicKey,
      logger: createLogger(cli.jsonMode, streams),
      tx,
      restarted,
      signal: shutdownController.signal,
      deps: { ...options.deps, tempBaseDir },
    });
    return 0;
  } catch (err) {
    const isSignalAbort =
      interruptedExitCode !== null ||
      err instanceof InstallerAbortError ||
      shutdownController.signal.aborted;
    const runner = options.deps?.runner ?? runProcess;
    tx.rollbackAndCleanupSync((line) => streams.writeStderr(`${line}\n`));
    // The files are the previous ones again; what already restarted onto the new ones goes back too.
    if (!tx.rollbackFailed) {
      for (const service of restarted) {
        try {
          await restartService(service, runner);
          streams.writeStderr(
            `stitchwire-install: ${service.name}: restarted on the previous version\n`,
          );
        } catch (cause) {
          const detail = cause instanceof Error ? cause.message : String(cause);
          streams.writeStderr(
            `stitchwire-install: error: ${detail}; it runs the previous files once restarted\n`,
          );
        }
      }
    }
    // Written after the rollback has said its part and without a prefix: an application shows the last
    // stderr line to a person as it is.
    if (!isSignalAbort) {
      const message = err instanceof Error ? err.message : String(err);
      streams.writeStderr(`${message}\n`);
    }
    if (interruptedExitCode !== null) return interruptedExitCode;
    if (err instanceof InstallerError) return err.exitCode;
    return 1;
  } finally {
    tx.rollbackAndCleanupSync((line) => streams.writeStderr(`${line}\n`));
    releaseLock?.();
    if (options.signal !== undefined)
      options.signal.removeEventListener('abort', onExternalAbort);
    if (attachSignals) {
      process.off('SIGINT', onSigint);
      process.off('SIGTERM', onSigterm);
    }
  }
}
