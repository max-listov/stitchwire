import { writeSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import {
  buildJsonSummary,
  type CliOptions,
  createLogger,
  InstallerAbortError,
  InstallerError,
  type InstallerLogger,
  isDirInPath,
  type OutputStreams,
  parseCliArgs,
  type ResolvedEnv,
  resolveEnvironment,
  USAGE_TEXT,
} from './cli.ts';
import {
  backupExistingDestination,
  checkDestSlots,
  defaultFsOps,
  type FsOps,
  inspectRegularFile,
  type InstallTarget,
  InstallTransaction,
  verifyInstalledFiles,
  writeExclusiveCopy,
} from './install.ts';
import {
  checkAppSlot,
  checkMacosAppTools,
  copyAppBesideDestination,
  findAppEntry,
  MACOS_APP_NAME,
  registerLaunchServices,
  type StagedMacosApp,
  stageMacosApp,
  tryLstat,
  tryStat,
  verifyCodesign,
  type WhichFn,
} from './macos-app.ts';
import {
  probeExistingVersion,
  type ProcessRunner,
  runProcess,
  throwIfAborted,
  verifyStagedBinaryVersion,
} from './process.ts';
import { fetchToFile, loadCustomCa, resolveReleaseBase, type TransportOptions } from './transport.ts';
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
  which?: WhichFn;
  transport?: Omit<TransportOptions, 'caPem' | 'signal'>;
  bunExecPath?: string;
  tempBaseDir?: string;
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
  const text = reason instanceof Error ? reason.message : typeof reason === 'string' ? reason : '';
  if (text === 'SIGINT') return 130;
  if (text === 'SIGTERM') return 143;
  return null;
}

async function performPhase2Swap(params: {
  targets: readonly InstallTarget[];
  pendingIndices: readonly number[];
  destPaths: readonly string[];
  stagedAppState: StagedMacosApp | null;
  withMacosApp: boolean;
  appDir: string;
  tx: InstallTransaction;
  fsOps: FsOps;
  runner: ProcessRunner;
  signal?: AbortSignal;
}): Promise<void> {
  const {
    targets,
    pendingIndices,
    destPaths,
    stagedAppState,
    withMacosApp,
    appDir,
    tx,
    fsOps,
    runner,
    signal,
  } = params;
  const appPending = stagedAppState?.pending === true;

  checkDestSlots(destPaths, fsOps);
  if (withMacosApp) checkAppSlot(appDir, fsOps);

  for (const index of pendingIndices) {
    const target = targets[index];
    const paths = tx.targets[index];
    if (target === undefined || paths === undefined) continue;
    fsOps.mkdirSync(dirname(target.dest), { recursive: true });
    writeExclusiveCopy(target.staged, paths.installPath, target.mode, fsOps);
    backupExistingDestination(target.dest, paths.prevPath, fsOps);
  }

  if (appPending && stagedAppState !== null) {
    tx.appStageDir = await copyAppBesideDestination({
      stagedApp: stagedAppState.stagedApp,
      appDir,
      suffix: tx.suffix,
      runner,
      fsOps,
      signal,
      onStageDirCreated(stageDir) {
        tx.appStageDir = stageDir;
      },
    });
    if (stagedAppState.appOrigPath !== null && tryLstat(fsOps, stagedAppState.appOrigPath)?.isDirectory()) {
      tx.appPrev = join(appDir, `${MACOS_APP_NAME}.prev.${tx.suffix}.noindex`);
    }
  }

  checkDestSlots(destPaths, fsOps);
  if (withMacosApp) checkAppSlot(appDir, fsOps);
  throwIfAborted(signal);

  tx.replacing = true;
  for (const index of pendingIndices) {
    const target = targets[index];
    const paths = tx.targets[index];
    if (target === undefined || paths === undefined) continue;
    const destInfo = tryLstat(fsOps, target.dest);
    if (
      destInfo !== null &&
      (destInfo.isDirectory() ||
        (destInfo.isSymbolicLink() && tryStat(fsOps, target.dest)?.isDirectory() === true))
    ) {
      throw new InstallerError(`destination ${target.dest} is a directory; refusing to overwrite`);
    }
    tx.replacedIndices.push(index);
    fsOps.renameSync(paths.installPath, target.dest);
  }

  if (appPending && stagedAppState !== null && tx.appStageDir !== null) {
    if (
      stagedAppState.appOrigPath !== null &&
      tx.appPrev !== null &&
      tryLstat(fsOps, stagedAppState.appOrigPath)?.isDirectory()
    ) {
      fsOps.renameSync(stagedAppState.appOrigPath, tx.appPrev);
      tx.appBackedUp = true;
    }
    throwIfAborted(signal);
    tx.appReplaced = true;
    fsOps.renameSync(join(tx.appStageDir, MACOS_APP_NAME), stagedAppState.appDest);
    const postSwapSigned = await verifyCodesign(stagedAppState.appDest, runner, signal);
    throwIfAborted(signal);
    if (!postSwapSigned) {
      throw new InstallerError('installed StitchWire.app failed post-swap codesign verification');
    }
    if (findAppEntry(appDir, MACOS_APP_NAME, fsOps) !== MACOS_APP_NAME) {
      throw new InstallerError('installed bundle directory casing is not StitchWire.app');
    }
  }

  verifyInstalledFiles(targets, fsOps);
  throwIfAborted(signal);
  tx.commit();
}

export async function runInstall(params: {
  cli: CliOptions;
  resolved: ResolvedEnv;
  embeddedPublicKey: string;
  logger: InstallerLogger;
  tx: InstallTransaction;
  signal?: AbortSignal;
  deps?: InstallDeps;
}): Promise<void> {
  const { cli, resolved, embeddedPublicKey, logger, tx, signal, deps } = params;
  const fsOps = deps?.fsOps ?? defaultFsOps;
  const runner = deps?.runner ?? runProcess;
  const which = deps?.which ?? ((cmd: string) => Bun.which(cmd));
  const bunExecPath = deps?.bunExecPath ?? process.execPath;

  const baseUrl = resolveReleaseBase({
    releaseBase: resolved.releaseBase,
    repo: resolved.repo,
    pinnedVersion: resolved.pinnedVersion,
  });
  const caPem = loadCustomCa(resolved.curlCaBundle);
  const transport: TransportOptions = { ...deps?.transport, caPem, signal };

  const verificationKey =
    cli.pubkeyFile !== null
      ? loadExternalPublicKey(cli.pubkeyFile)
      : parseEmbeddedEd25519Key(embeddedPublicKey);

  if (cli.withMacosApp) checkMacosAppTools(which);

  const binDest = join(resolved.binDir, 'stitchwire');
  const previousVersion = await probeExistingVersion({
    binDest,
    bunExecPath,
    lstat: fsOps.lstatSync,
    access: fsOps.accessSync,
    runner,
    signal,
  });

  tx.tmpDir = fsOps.mkdtempSync(join(deps?.tempBaseDir ?? tmpdir(), 'stitchwire-install-'));
  const { version, candidateFile, sums } = await fetchAndVerifyRelease({
    baseUrl,
    pinnedVersion: resolved.pinnedVersion,
    verificationKey,
    transport,
    logger,
  });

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
  if (cli.withMacosApp) checkAppSlot(resolved.appDir, fsOps);

  // Phase 1: download and verify every changed file; nothing installed is touched yet.
  const targets: InstallTarget[] = [];
  const pendingIndices: number[] = [];
  for (let i = 0; i < rawTargets.length; i += 1) {
    const spec = rawTargets[i];
    if (spec === undefined) continue;
    const wantSha = sums.get(spec.remote);
    if (wantSha === undefined) throw new InstallerError(`SHA256SUMS does not list ${spec.remote}`);
    const target: InstallTarget = { ...spec, wantSha };
    targets.push(target);
    fsOps.mkdirSync(dirname(target.staged), { recursive: true, mode: 0o700 });

    const existing = inspectRegularFile(target.dest, fsOps);
    if (existing !== null && existing.mode === target.mode && existing.sha256 === wantSha) {
      logger.say(`${target.dest}: already ${version} (unchanged)`);
      writeExclusiveCopy(target.dest, target.staged, 0o600, fsOps);
      continue;
    }
    logger.say(`downloading ${target.remote}…`);
    const downloaded = await fetchToFile(`${baseUrl}/${target.remote}`, target.staged, transport);
    if (downloaded.sha256 !== wantSha) {
      throw new InstallerError(
        `${target.remote} checksum mismatch (expected ${wantSha}, got ${downloaded.sha256}); existing installation untouched`,
      );
    }
    pendingIndices.push(i);
  }

  let stagedAppState: StagedMacosApp | null = null;
  if (cli.withMacosApp) {
    stagedAppState = await stageMacosApp({
      version,
      arch: resolved.arch,
      baseUrl,
      sums,
      tmpDir: tx.tmpDir,
      appDir: resolved.appDir,
      logger,
      runner,
      fsOps,
      transport,
    });
    tx.appDest = stagedAppState.appDest;
    tx.appOrigPath = stagedAppState.appOrigPath;
  }

  const binTarget = targets[0];
  if (binTarget === undefined) throw new InstallerError('missing runtime installation target');
  await verifyStagedBinaryVersion({
    stagedBinPath: binTarget.staged,
    expectedVersion: version,
    bunExecPath,
    runner,
    signal,
  });

  const appPending = stagedAppState?.pending === true;
  const changed = pendingIndices.length > 0 || appPending;
  if (changed) {
    await performPhase2Swap({
      targets,
      pendingIndices,
      destPaths,
      stagedAppState,
      withMacosApp: cli.withMacosApp,
      appDir: resolved.appDir,
      tx,
      fsOps,
      runner,
      signal,
    });
  } else {
    verifyInstalledFiles(targets, fsOps);
    tx.commit();
  }

  if (appPending && stagedAppState !== null) {
    if (!resolved.skipLaunchServices) {
      await registerLaunchServices({
        appDir: resolved.appDir,
        appDest: stagedAppState.appDest,
        existingAppName: stagedAppState.existingAppName,
        runner,
        fsOps,
        signal,
      });
    }
    logger.say(`${stagedAppState.appDest}: installed ${version} (checksum and codesign verified)`);
  }
  for (const index of pendingIndices) {
    const target = targets[index];
    if (target !== undefined) {
      logger.say(`${target.dest}: installed ${version} (checksum matches SHA256SUMS)`);
    }
  }
  logger.say(`ready: stitchwire ${version} (${resolved.platform}-${resolved.arch})`);

  let pathWarning: string | null = null;
  if (!isDirInPath(resolved.pathEnv, resolved.binDir)) {
    pathWarning = `add ${resolved.binDir} to your PATH to invoke \`stitchwire\` directly`;
    logger.say(`note: ${pathWarning}`);
  }
  if (cli.jsonMode) {
    const configured =
      resolved.configDir.length > 0 &&
      (tryStat(fsOps, join(resolved.configDir, 'node.json'))?.isFile() === true ||
        tryStat(fsOps, join(resolved.configDir, 'broker.json'))?.isFile() === true);
    logger.stdoutLine(
      JSON.stringify(
        buildJsonSummary({
          previousVersion,
          installedVersion: version,
          changed,
          binPath: binDest,
          configured,
          pathWarning,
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
    options.deps?.tempBaseDir ?? (env.TMPDIR && env.TMPDIR.length > 0 ? env.TMPDIR : undefined);

  try {
    const embeddedPublicKey = validateEmbeddedPublicKey(rawEmbeddedKey);
    const cli = parseCliArgs(argv);
    if (cli.help) {
      streams.writeStdout(USAGE_TEXT);
      return 0;
    }

    const resolved = resolveEnvironment(
      env,
      options.platform ?? process.platform,
      options.arch ?? process.arch,
      cli.withMacosApp,
    );
    await runInstall({
      cli,
      resolved,
      embeddedPublicKey,
      logger: createLogger(cli.jsonMode, streams),
      tx,
      signal: shutdownController.signal,
      deps: { ...options.deps, tempBaseDir },
    });
    return 0;
  } catch (err) {
    const isSignalAbort =
      interruptedExitCode !== null || err instanceof InstallerAbortError || shutdownController.signal.aborted;
    if (!isSignalAbort) {
      const message =
        err instanceof InstallerError ? err.message : err instanceof Error ? err.message : String(err);
      streams.writeStderr(`stitchwire-install: error: ${message}\n`);
    }
    tx.rollbackAndCleanupSync((line) => streams.writeStderr(`${line}\n`));
    if (interruptedExitCode !== null) return interruptedExitCode;
    if (err instanceof InstallerError) return err.exitCode;
    return 1;
  } finally {
    tx.rollbackAndCleanupSync((line) => streams.writeStderr(`${line}\n`));
    if (options.signal !== undefined) options.signal.removeEventListener('abort', onExternalAbort);
    if (attachSignals) {
      process.off('SIGINT', onSigint);
      process.off('SIGTERM', onSigterm);
    }
  }
}
