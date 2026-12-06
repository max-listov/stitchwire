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
  checkDestSlots,
  defaultFsOps,
  type FsOps,
  inspectRegularFile,
  type InstallTarget,
  verifyInstalledFiles,
  writeExclusiveCopy,
} from './install.ts';
import {
  checkAppSlot,
  checkMacosAppTools,
  MACOS_APP_NAME,
  type StagedMacosApp,
  stageMacosApp,
  tryLstat,
  tryStat,
  type WhichFn,
} from './macos-app.ts';
import {
  type InstallerAppStagingOptions,
  registerLaunchServices,
  registerLaunchServicesPath,
  unregisterLaunchServicesPath,
} from './macos-launchservices.ts';
import { performPhase2Swap } from './phase2.ts';
import {
  probeExistingVersion,
  type ProcessRunner,
  runProcess,
  verifyStagedBinaryVersion,
} from './process.ts';
import { InstallTransaction } from './transaction.ts';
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
  appStaging?: InstallerAppStagingOptions;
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
      home: resolved.home,
      skipLaunchServices: resolved.skipLaunchServices,
      appStaging: deps?.appStaging,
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
        // Any pre-existing bundle (including mismatched casing) was already unregistered before swap.
        existingAppName: null,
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
  let resolved: ResolvedEnv | null = null;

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
    const runner = options.deps?.runner ?? runProcess;
    const stagedCopy = tx.appStageDir !== null ? join(tx.appStageDir, MACOS_APP_NAME) : null;
    if (
      resolved !== null &&
      !resolved.skipLaunchServices &&
      stagedCopy !== null &&
      tryLstat(fsOps, stagedCopy) !== null
    ) {
      await unregisterLaunchServicesPath({
        appPath: stagedCopy,
        runner,
        fsOps,
        bestEffort: true,
      });
    }
    tx.rollbackAndCleanupSync((line) => streams.writeStderr(`${line}\n`));
    if (
      resolved !== null &&
      !resolved.skipLaunchServices &&
      tx.appUnregisteredPath !== null &&
      !tx.rollbackFailed &&
      tryLstat(fsOps, tx.appUnregisteredPath)?.isDirectory() === true
    ) {
      await registerLaunchServicesPath({
        appPath: tx.appUnregisteredPath,
        runner,
        fsOps,
        bestEffort: true,
      });
    }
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
