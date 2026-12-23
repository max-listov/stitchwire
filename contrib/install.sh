#!/usr/bin/env bash
# StitchWire standalone runtime installer — idempotent, integrity-checked, zero external deps beyond bash and Bun:
#   curl -fsSL https://github.com/max-listov/stitchwire/releases/latest/download/install.sh | bash
#
# Generated from scripts/installer/ by `bun run build:installer`. Do not edit directly.
#
# Installs the standalone `stitchwire` runtime into $STITCHWIRE_PREFIX/bin/stitchwire
# (default ~/.local/bin/stitchwire) and, on macOS, places its native lock-identity sidecar at
# $STITCHWIRE_PREFIX/native/darwin-<arch>.node. With `--with-macos-app` on macOS, also verifies and
# installs the signed `StitchWire.app` bundle into $STITCHWIRE_APP_DIR/StitchWire.app
# (default ~/Applications/StitchWire.app). Re-running on an up-to-date machine fetches only
# the signed checksum list and manifest and changes no files.
#
# The release signer authenticates SHA256SUMS with Ed25519. Its public key ships in this installer,
# independently of the asset mirror; `--pubkey <file>` verifies against an external SPKI PEM Ed25519
# public key instead. The checksum list covers manifest.json, install.sh and every published artifact.
# Every file is downloaded and checked, and the new runtime answers `--version` from a
# staged copy, before any installed file is replaced. Downloads are https only; a plain http:// base
# is accepted for this machine alone (127.0.0.0/8, ::1, localhost), and no redirect leaves https.
# The runtime's file name is not taken from the manifest: it is stitchwire-<version>, and the manifest
# must list exactly that. A release older than the stitch-release/1 manifest installs with the
# install.sh published beside it. This installer is for a single machine; it is not how a fleet rolls back.
#
# The same command installs and upgrades. It never downgrades, one installation runs per prefix at a
# time, and a node is never upgraded above the oldest of its brokers. After an upgrade it restarts the
# systemd or launchd services that run the installed file and waits until they run the new version and
# the node is back on its broker; otherwise the previous files and services are put back.
#
# Requires bash and Bun (https://bun.sh); this script never installs Bun.
# `--with-macos-app` on macOS additionally requires tar, codesign, plutil and ditto.
#
# Options:
#   --version <X.Y.Z>        Install exactly this release (default: latest)
#   --from <folder>          Take the release files from a local folder: no network, the same checks
#   --no-install-bun         Accepted for callers that install several tools; Bun is never installed
#   --json                   Emit machine-readable JSON on stdout (progress messages go to stderr)
#   --pubkey <file>          Verify SHA256SUMS.sig with an Ed25519 SPKI PEM public key file
#   --with-macos-app         On macOS, install the signed StitchWire.app archive to $STITCHWIRE_APP_DIR
#   -h, --help               Print this usage summary
#
# Exit codes: 0 done, 1 error, 2 refused by a rule (downgrade, second installer, version above the
# brokers, unsupported machine), 3 the release did not arrive or its signature, checksums or manifest
# do not hold. The last line on stderr is the reason.
#
# Environment overrides:
#   STITCHWIRE_REPO          GitHub owner/repo (default: max-listov/stitchwire)
#   STITCHWIRE_RELEASE_BASE  Override release asset base URL (for mirrors or isolated tests)
#   STITCHWIRE_PREFIX        Installation prefix (default: $HOME/.local)
#   STITCHWIRE_APP_DIR       macOS .app install directory for --with-macos-app (default: $HOME/Applications)
#   STITCHWIRE_SKIP_LAUNCHSERVICES  Set to 1 to skip macOS LaunchServices registration after --with-macos-app (0|1, default: 0)
#   STITCHWIRE_CONFIG_DIR    Config directory of this machine's node or broker (default: $HOME/.config/stitchwire)
#   STITCHWIRE_BUN           Explicit path to bun executable (default: `bun` on PATH, then ~/.bun/bin/bun)
set -euo pipefail
RELEASE_PUBLIC_KEY='0MFAOg326fFnUfZakiWAzOjZaTZn4iqby-r2mntzB2c'

die() { printf '%s\n' "$1" >&2; exit 1; }

# The whole script is one function called on its last line, so a download cut short runs nothing.
main() {
  local bun="${STITCHWIRE_BUN:-$(command -v bun 2>/dev/null || true)}"
  if [ -z "$bun" ] && [ -n "${HOME:-}" ] && [ -f "${HOME}/.bun/bin/bun" ] && [ -x "${HOME}/.bun/bin/bun" ]; then
    bun="${HOME}/.bun/bin/bun"
  fi
  [ -n "$bun" ] || die "bun not found: install it first (https://bun.sh) or set STITCHWIRE_BUN"
  [ -f "$bun" ] && [ -x "$bun" ] || die "bun executable not found or not executable: ${bun}"

  STITCHWIRE_RELEASE_PUBLIC_KEY="$RELEASE_PUBLIC_KEY" exec "$bun" --no-install - -- "$@" <<'__STITCHWIRE_INSTALLER_EOF__'
// @bun
// scripts/installer/env.ts
var processEnv = process.env;

// scripts/installer/main.ts
import { writeSync as writeSync3 } from "fs";
import { tmpdir } from "os";
import { dirname as dirname6, join as join7 } from "path";

// scripts/installer/app-files.ts
function errnoCode(error) {
  if (typeof error !== "object" || error === null || !("code" in error))
    return;
  return typeof error.code === "string" ? error.code : undefined;
}
var MACOS_APP_NAME = "StitchWire.app";
function tryLstat(fsOps, path) {
  try {
    return fsOps.lstatSync(path);
  } catch (err) {
    const code = errnoCode(err);
    if (code === "ENOENT" || code === "ENOTDIR")
      return null;
    throw err;
  }
}
function tryStat(fsOps, path) {
  try {
    return fsOps.statSync(path);
  } catch (err) {
    const code = errnoCode(err);
    if (code === "ENOENT" || code === "ENOTDIR")
      return null;
    throw err;
  }
}

// scripts/installer/cli.ts
import { join } from "path";
var DEFAULT_REPO = "max-listov/stitchwire";
var REPO_PATTERN = /^[A-Za-z0-9._-]+\/[A-Za-z0-9._-]+$/;
var VERSION_PIN_PATTERN = /^v?[0-9]+\.[0-9]+\.[0-9]+$/;
var SEMVER_PATTERN = /^[0-9]+\.[0-9]+\.[0-9]+$/;
var USAGE_TEXT = `Usage: install.sh [--version <X.Y.Z>] [--from <folder>] [--pubkey <spki-pem-file>] [--json]
                  [--with-macos-app] [--no-install-bun] [--help]

Options:
  --version <X.Y.Z>  Install exactly this release (default: the latest one)
  --from <folder>    Take the release files from a local folder instead of the network
  --pubkey <file>    Verify SHA256SUMS.sig with an external Ed25519 SPKI PEM public key file
  --json             Emit one JSON summary line on stdout (progress goes to stderr)
  --with-macos-app   On macOS, install signed StitchWire.app into $STITCHWIRE_APP_DIR
  --no-install-bun   Accepted for callers that install several tools; this installer never installs Bun
  -h, --help         Show this help text

Exit codes: 0 done, 1 error, 2 refused by a rule, 3 the release did not arrive or did not verify
`;

class InstallerError extends Error {
  exitCode;
  constructor(message, options) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.name = "InstallerError";
    this.exitCode = options?.exitCode ?? 1;
  }
}

class RefusalError extends InstallerError {
  constructor(message, options) {
    super(message, { ...options, exitCode: 2 });
    this.name = "RefusalError";
  }
}

class ReleaseSetError extends InstallerError {
  constructor(message, options) {
    super(message, { ...options, exitCode: 3 });
    this.name = "ReleaseSetError";
  }
}

class InstallerAbortError extends Error {
  constructor(message = "installation interrupted", options) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.name = "InstallerAbortError";
  }
}
function createLogger(jsonMode, streams) {
  return {
    say(message) {
      const line = `stitchwire-install: ${message}
`;
      if (jsonMode) {
        streams.writeStderr(line);
      } else {
        streams.writeStdout(line);
      }
    },
    stdoutLine(line) {
      streams.writeStdout(`${line}
`);
    }
  };
}
var VALUE_OPTIONS = new Map([
  ["--version", "a release version of the form X.Y.Z"],
  ["--from", "a path to a folder with the release files"],
  ["--pubkey", "a path to an Ed25519 SPKI PEM public key file"]
]);
function parseCliArgs(argv) {
  const flags = new Set;
  const values = new Map;
  for (let i = 0;i < argv.length; i += 1) {
    const arg = argv[i] ?? "";
    const equals = arg.indexOf("=");
    const name = equals < 0 ? arg : arg.slice(0, equals);
    const wanted = VALUE_OPTIONS.get(name);
    if (wanted !== undefined) {
      const value = equals < 0 ? argv[++i] : arg.slice(equals + 1);
      if (value === undefined || value === "")
        throw new InstallerError(`${name} requires ${wanted}`);
      if (values.has(name))
        throw new InstallerError(`${name} is given twice`);
      values.set(name, value);
    } else if (["--json", "--with-macos-app", "--no-install-bun", "-h", "--help"].includes(arg)) {
      flags.add(arg);
    } else {
      throw new InstallerError(`unknown option: ${arg}`);
    }
  }
  const version = values.get("--version");
  return {
    jsonMode: flags.has("--json"),
    version: version === undefined ? null : parseVersionOption(version),
    fromFolder: values.get("--from") ?? null,
    pubkeyFile: values.get("--pubkey") ?? null,
    withMacosApp: flags.has("--with-macos-app"),
    help: flags.has("-h") || flags.has("--help")
  };
}
function validateRepo(repo) {
  if (!REPO_PATTERN.test(repo)) {
    throw new InstallerError(`STITCHWIRE_REPO must be of the form owner/repo (got '${repo}')`);
  }
  const [owner, name] = repo.split("/");
  if (owner === "." || owner === ".." || name === "." || name === "..") {
    throw new InstallerError(`STITCHWIRE_REPO must be of the form owner/repo (got '${repo}')`);
  }
  return repo;
}
function parseVersionOption(raw) {
  if (!VERSION_PIN_PATTERN.test(raw)) {
    throw new InstallerError(`--version must be of the form X.Y.Z or vX.Y.Z (got '${raw}')`);
  }
  return raw.replace(/^v/, "");
}
function compareVersions(left, right) {
  if (!SEMVER_PATTERN.test(left) || !SEMVER_PATTERN.test(right))
    return null;
  const a = left.split(".").map(Number);
  const b = right.split(".").map(Number);
  for (let index = 0;index < 3; index += 1) {
    const difference = (a[index] ?? 0) - (b[index] ?? 0);
    if (difference !== 0)
      return Math.sign(difference);
  }
  return 0;
}
function parseSkipLaunchServices(raw) {
  if (raw === undefined || raw === "" || raw === "0")
    return false;
  if (raw === "1")
    return true;
  throw new InstallerError(`STITCHWIRE_SKIP_LAUNCHSERVICES must be '0' or '1' (got '${raw}')`);
}
function resolveEnvironment(env, platformRaw, archRaw, withMacosApp) {
  let platform;
  if (platformRaw === "darwin") {
    platform = "darwin";
  } else if (platformRaw === "linux") {
    platform = "linux";
  } else {
    throw new RefusalError(`unsupported OS '${platformRaw}' (StitchWire runtime supports Linux and macOS only)`);
  }
  let arch;
  if (archRaw === "arm64") {
    arch = "arm64";
  } else if (archRaw === "x64") {
    arch = "x64";
  } else {
    throw new RefusalError(`unsupported architecture '${archRaw}' (supported: arm64, x64)`);
  }
  if (withMacosApp && platform !== "darwin") {
    throw new InstallerError("--with-macos-app is supported on macOS (darwin) only");
  }
  const repoRaw = env.STITCHWIRE_REPO && env.STITCHWIRE_REPO.length > 0 ? env.STITCHWIRE_REPO : DEFAULT_REPO;
  const repo = validateRepo(repoRaw);
  if (env.STITCHWIRE_VERSION) {
    throw new InstallerError("STITCHWIRE_VERSION is not read: pass --version <X.Y.Z>");
  }
  const releaseBase = env.STITCHWIRE_RELEASE_BASE && env.STITCHWIRE_RELEASE_BASE.length > 0 ? env.STITCHWIRE_RELEASE_BASE : null;
  const home = env.HOME && env.HOME.length > 0 ? env.HOME : "";
  const prefix = env.STITCHWIRE_PREFIX && env.STITCHWIRE_PREFIX.length > 0 ? env.STITCHWIRE_PREFIX : home ? join(home, ".local") : "";
  if (prefix.length === 0) {
    throw new InstallerError("STITCHWIRE_PREFIX or HOME must be set");
  }
  const appDir = env.STITCHWIRE_APP_DIR && env.STITCHWIRE_APP_DIR.length > 0 ? env.STITCHWIRE_APP_DIR : home ? join(home, "Applications") : "";
  if (withMacosApp && appDir.length === 0) {
    throw new InstallerError("STITCHWIRE_APP_DIR or HOME must be set for --with-macos-app");
  }
  const configDir = env.STITCHWIRE_CONFIG_DIR && env.STITCHWIRE_CONFIG_DIR.length > 0 ? env.STITCHWIRE_CONFIG_DIR : home ? join(home, ".config", "stitchwire") : "";
  const curlCaBundle = env.CURL_CA_BUNDLE && env.CURL_CA_BUNDLE.length > 0 ? env.CURL_CA_BUNDLE : null;
  const skipLaunchServices = parseSkipLaunchServices(env.STITCHWIRE_SKIP_LAUNCHSERVICES);
  return {
    platform,
    arch,
    home,
    repo,
    releaseBase,
    prefix,
    binDir: join(prefix, "bin"),
    nativeDir: join(prefix, "native"),
    appDir,
    configDir,
    curlCaBundle,
    skipLaunchServices,
    pathEnv: env.PATH ?? ""
  };
}
function isDirInPath(pathEnv, binDir) {
  return pathEnv.split(":").includes(binDir);
}
function buildJsonSummary(params) {
  const { previousVersion } = params;
  const fromVersion = previousVersion !== null && SEMVER_PATTERN.test(previousVersion) ? previousVersion : null;
  return {
    tool: "stitchwire",
    action: fromVersion === null ? "installed" : fromVersion === params.version ? "noop" : "updated",
    fromVersion,
    toVersion: params.version,
    changed: params.changed,
    path: params.binPath,
    configured: params.configured,
    restarted: [...params.restarted],
    warnings: [...params.warnings]
  };
}

// scripts/installer/process.ts
import { constants as fsConstants } from "fs";
var EXISTING_VERSION_TIMEOUT_MS = 1e4;
var STAGED_VERSION_TIMEOUT_MS = 15000;
var TAR_EXTRACT_TIMEOUT_MS = 60000;
var CODESIGN_VERIFY_TIMEOUT_MS = 30000;
var PLUTIL_TIMEOUT_MS = 1e4;
var DITTO_COPY_TIMEOUT_MS = 60000;
var LSREGISTER_TIMEOUT_MS = 15000;
var CHILD_KILL_GRACE_MS = 2000;
var DEFAULT_MAX_OUTPUT_BYTES = 1 * 1024 * 1024;
async function readBoundedStream(stream, maxBytes, abortSignal) {
  if (stream === undefined || typeof stream === "number")
    return "";
  const reader = stream.getReader();
  const onAbort = () => {
    reader.cancel().catch(() => {
      return;
    });
  };
  if (abortSignal !== undefined) {
    if (abortSignal.aborted) {
      onAbort();
    } else {
      abortSignal.addEventListener("abort", onAbort, { once: true });
    }
  }
  const chunks = [];
  let total = 0;
  try {
    while (true) {
      if (abortSignal?.aborted) {
        await reader.cancel().catch(() => {
          return;
        });
        break;
      }
      const { done, value } = await reader.read();
      if (done)
        break;
      if (value.byteLength === 0)
        continue;
      if (total < maxBytes) {
        const remaining = maxBytes - total;
        const slice = value.byteLength <= remaining ? value : value.subarray(0, remaining);
        chunks.push(slice);
        total += slice.byteLength;
      }
      if (total >= maxBytes) {
        await reader.cancel().catch(() => {
          return;
        });
        break;
      }
    }
  } catch {} finally {
    abortSignal?.removeEventListener("abort", onAbort);
    reader.releaseLock();
  }
  const combined = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder("utf-8").decode(combined);
}
async function runProcess(argv, options) {
  if (options.signal?.aborted) {
    throw new InstallerAbortError("interrupted before starting subprocess", {
      cause: options.signal.reason
    });
  }
  const maxBytes = options.maxOutputBytes ?? DEFAULT_MAX_OUTPUT_BYTES;
  const child = Bun.spawn([...argv], {
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
    env: options.env ?? processEnv,
    cwd: options.cwd
  });
  let timedOut = false;
  let aborted = false;
  let killEscalated = false;
  let killGraceTimer = null;
  const terminateChild = () => {
    if (killEscalated)
      return;
    killEscalated = true;
    try {
      child.kill("SIGTERM");
    } catch {}
    killGraceTimer = setTimeout(() => {
      try {
        child.kill("SIGKILL");
      } catch {}
    }, CHILD_KILL_GRACE_MS);
  };
  const timeoutTimer = setTimeout(() => {
    timedOut = true;
    terminateChild();
  }, options.timeoutMs);
  const onAbort = () => {
    aborted = true;
    terminateChild();
  };
  options.signal?.addEventListener("abort", onAbort, { once: true });
  const streamAbort = new AbortController;
  const stdoutPromise = readBoundedStream(child.stdout, maxBytes, streamAbort.signal);
  const stderrPromise = readBoundedStream(child.stderr, maxBytes, streamAbort.signal);
  try {
    const exitCode = await child.exited;
    if (timedOut || aborted || options.signal?.aborted) {
      streamAbort.abort();
    }
    const [stdout, stderr] = await Promise.all([stdoutPromise, stderrPromise]);
    return {
      exitCode,
      signalCode: child.signalCode === null ? null : String(child.signalCode),
      stdout,
      stderr,
      timedOut,
      aborted: aborted || Boolean(options.signal?.aborted)
    };
  } finally {
    clearTimeout(timeoutTimer);
    if (killGraceTimer !== null)
      clearTimeout(killGraceTimer);
    options.signal?.removeEventListener("abort", onAbort);
  }
}
function throwIfAborted(signal) {
  if (signal?.aborted) {
    throw new InstallerAbortError("installation interrupted", { cause: signal.reason });
  }
}
async function probeExistingVersion(params) {
  const { binDest, bunExecPath, lstat, access, runner, signal } = params;
  let isRegular = false;
  try {
    isRegular = lstat(binDest).isFile();
  } catch {
    return null;
  }
  if (!isRegular)
    return null;
  try {
    access(binDest, fsConstants.R_OK);
  } catch {
    return null;
  }
  const probe = await runner([bunExecPath, "--no-install", binDest, "--version"], {
    timeoutMs: EXISTING_VERSION_TIMEOUT_MS,
    signal
  });
  if (probe.aborted || signal?.aborted) {
    throw new InstallerAbortError("existing version probe interrupted");
  }
  if (probe.exitCode === 0 && !probe.timedOut) {
    const trimmed = probe.stdout.trim();
    if (trimmed.length > 0)
      return trimmed;
  }
  return null;
}
async function verifyStagedBinaryVersion(params) {
  const { stagedBinPath, expectedVersion, bunExecPath, runner, signal } = params;
  const probe = await runner([bunExecPath, "--no-install", stagedBinPath, "--version"], {
    timeoutMs: STAGED_VERSION_TIMEOUT_MS,
    signal
  });
  if (probe.aborted || signal?.aborted) {
    throw new InstallerAbortError("staged version check interrupted");
  }
  if (probe.timedOut) {
    throw new InstallerError("the downloaded binary timed out reporting --version; existing installation untouched");
  }
  const reported = probe.stdout.trim();
  if (probe.exitCode !== 0 || reported !== expectedVersion) {
    throw new InstallerError(`the downloaded binary reported '${reported}', expected '${expectedVersion}'; existing installation untouched`);
  }
}

// scripts/installer/brief.ts
var BRIEF_TIMEOUT_MS = 30000;
var field = (value, name) => typeof value === "object" && value !== null ? Reflect.get(value, name) : undefined;
function parseDaemon(value) {
  const role = field(value, "role");
  const running = field(value, "running");
  const version = field(value, "version");
  const connected = field(value, "connected");
  if (role !== "node" && role !== "broker")
    return null;
  if (typeof running !== "boolean")
    return null;
  return {
    role,
    running,
    version: typeof version === "string" ? version : null,
    connected: typeof connected === "boolean" ? connected : null
  };
}
function parseBrief(text) {
  let value;
  try {
    value = JSON.parse(text);
  } catch {
    return null;
  }
  const update = field(value, "update");
  const maxVersion = field(update, "maxVersion");
  const reason = field(update, "reason");
  const daemons = field(value, "daemons");
  const brokers = field(value, "brokers");
  if (field(value, "tool") !== "stitchwire" || !Array.isArray(daemons) || !Array.isArray(brokers))
    return null;
  if (update !== null && (typeof maxVersion !== "string" || typeof reason !== "string"))
    return null;
  const parsed = daemons.map(parseDaemon);
  if (parsed.some((daemon) => daemon === null))
    return null;
  return {
    update: typeof maxVersion === "string" && typeof reason === "string" ? { maxVersion, reason } : null,
    daemons: parsed.filter((daemon) => daemon !== null),
    brokersKnown: brokers.length > 0 && brokers.every((broker) => typeof field(broker, "version") === "string")
  };
}
async function readBrief(params) {
  const { binary, bunExecPath, env, runner, signal } = params;
  const shown = await runner([bunExecPath, "--no-install", binary, "status", "--brief", "--json"], {
    timeoutMs: BRIEF_TIMEOUT_MS,
    env,
    signal
  });
  throwIfAborted(signal);
  return shown.exitCode === 0 && !shown.timedOut ? parseBrief(shown.stdout) : null;
}
function refuseAboveCeiling(brief, version) {
  if (brief === null)
    throw new RefusalError(`stitchwire ${version} cannot say which version this machine may run`);
  const { update } = brief;
  if (update === null || brief.daemons.some((daemon) => daemon.role === "broker"))
    return;
  if (!brief.brokersKnown)
    throw new RefusalError(`not upgrading to ${version}: ${update.reason}`);
  const order = compareVersions(version, update.maxVersion);
  if (order === null)
    throw new InstallerError(`cannot compare ${version} with the ceiling '${update.maxVersion}'`);
  if (order > 0)
    throw new RefusalError(`not upgrading to ${version}: ${update.reason}; the highest version is ${update.maxVersion} (--version ${update.maxVersion})`);
}

// scripts/installer/install.ts
import { createHash } from "crypto";
import nodeFs from "fs";

// scripts/installer/macos-app.ts
import { constants as fsConstants3 } from "fs";
import { dirname as dirname2, join as join3 } from "path";

// scripts/installer/macos-launchservices.ts
import { constants as fsConstants2 } from "fs";
import { dirname, join as join2, resolve } from "path";
var LSREGISTER_PATH = "/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister";
var MACOS_APP_BUNDLE_ID = "com.stitchwire.app";
function canonicalFsPath(fsOps, targetPath) {
  const resolved = resolve(targetPath);
  if (fsOps.realpathSync === undefined || tryLstat(fsOps, resolved) === null)
    return resolved;
  try {
    return fsOps.realpathSync(resolved);
  } catch {
    return resolved;
  }
}
function existingAncestorFs(fsOps, targetPath) {
  let current = resolve(targetPath);
  while (tryLstat(fsOps, current) === null) {
    const parent = dirname(current);
    if (parent === current)
      break;
    current = parent;
  }
  return current;
}
function resolveInstallerAppStagingRoot(appDir, fsOps, options = {}) {
  const home = options.home ?? "";
  const watchedRaw = options.watchedDirs ?? (home.length > 0 ? [join2(home, "Applications"), "/Applications"] : ["/Applications"]);
  const watched = watchedRaw.map((dir) => canonicalFsPath(fsOps, dir));
  const normalizedAppDir = canonicalFsPath(fsOps, appDir);
  const isWatched = watched.some((dir) => normalizedAppDir === dir || normalizedAppDir.startsWith(dir.endsWith("/") ? dir : `${dir}/`));
  if (!isWatched)
    return appDir;
  const cachesDir = options.cachesDir ?? (home.length > 0 ? join2(home, "Library", "Caches") : "");
  if (cachesDir.length === 0)
    return appDir;
  const preferred = join2(cachesDir, MACOS_APP_BUNDLE_ID, "install.noindex");
  const deviceId = options.deviceId ?? ((targetPath) => fsOps.statSync(targetPath).dev);
  try {
    if (deviceId(existingAncestorFs(fsOps, preferred)) === deviceId(existingAncestorFs(fsOps, appDir))) {
      return preferred;
    }
  } catch {
    return appDir;
  }
  return appDir;
}
function resolveLaunchServicesTarget(appPath, fsOps) {
  const { lstatSync, realpathSync } = fsOps;
  if (realpathSync === undefined)
    return appPath;
  if (lstatSync !== undefined && tryLstat({ lstatSync }, appPath) === null) {
    return appPath;
  }
  try {
    return realpathSync(appPath);
  } catch {
    return appPath;
  }
}
async function runLaunchServicesFlag(params) {
  const { flag, appPath, runner, fsOps, signal, bestEffort = false } = params;
  if (!bestEffort)
    throwIfAborted(signal);
  try {
    fsOps.accessSync(LSREGISTER_PATH, fsConstants2.X_OK);
  } catch {
    return;
  }
  const target = resolveLaunchServicesTarget(appPath, fsOps);
  try {
    const res = await runner([LSREGISTER_PATH, flag, target], {
      timeoutMs: LSREGISTER_TIMEOUT_MS,
      signal: bestEffort ? undefined : signal
    });
    if (!bestEffort && (res.aborted || signal?.aborted)) {
      throw new InstallerAbortError("lsregister interrupted");
    }
  } catch (err) {
    if (!bestEffort && (err instanceof InstallerAbortError || signal?.aborted))
      throw err;
  }
}
async function unregisterLaunchServicesPath(params) {
  await runLaunchServicesFlag({ ...params, flag: "-u" });
}
async function registerLaunchServicesPath(params) {
  await runLaunchServicesFlag({ ...params, flag: "-f" });
}
async function registerLaunchServices(params) {
  const { appDir, appDest, existingAppName, runner, fsOps, signal } = params;
  throwIfAborted(signal);
  if (existingAppName !== null && existingAppName !== MACOS_APP_NAME) {
    await unregisterLaunchServicesPath({
      appPath: join2(appDir, existingAppName),
      runner,
      fsOps,
      signal
    });
  }
  await registerLaunchServicesPath({ appPath: appDest, runner, fsOps, signal });
}

// scripts/installer/macos-app.ts
var REQUIRED_MACOS_TOOLS = ["tar", "codesign", "plutil", "ditto"];
function checkAncestorDirs(targetPath, fsOps) {
  let current = dirname2(targetPath);
  while (true) {
    const linfo = tryLstat(fsOps, current);
    if (linfo !== null) {
      if (linfo.isDirectory())
        return;
      if (linfo.isSymbolicLink()) {
        if (tryStat(fsOps, current)?.isDirectory())
          return;
      }
      throw new InstallerError(`destination parent ${current} is not a directory`);
    }
    const next = dirname2(current);
    if (next === current)
      return;
    current = next;
  }
}
function checkMacosAppTools(which = (cmd) => Bun.which(cmd)) {
  for (const tool of REQUIRED_MACOS_TOOLS) {
    if (which(tool) === null) {
      throw new InstallerError(`${tool} is required for --with-macos-app`);
    }
  }
}
function findAppEntry(appDir, expectedName, fsOps) {
  let entries;
  try {
    entries = fsOps.readdirSync(appDir);
  } catch (err) {
    const code = errnoCode(err);
    if (code === "ENOENT" || code === "ENOTDIR")
      return null;
    throw err;
  }
  const expectedLower = expectedName.toLowerCase();
  for (const entry of entries) {
    if (entry.toLowerCase() === expectedLower) {
      return entry;
    }
  }
  return null;
}
function checkAppSlot(appDir, fsOps) {
  checkAncestorDirs(join3(appDir, MACOS_APP_NAME), fsOps);
  const existingName = findAppEntry(appDir, MACOS_APP_NAME, fsOps);
  if (existingName !== null) {
    const existingPath = join3(appDir, existingName);
    const info = tryLstat(fsOps, existingPath);
    if (info !== null && !info.isDirectory()) {
      throw new InstallerError(`destination ${existingPath} is not a directory; refusing to overwrite`);
    }
  }
}
async function verifyCodesign(appPath, runner, signal) {
  throwIfAborted(signal);
  const result = await runner(["codesign", "--verify", "--deep", "--strict", appPath], {
    timeoutMs: CODESIGN_VERIFY_TIMEOUT_MS,
    signal
  });
  if (result.aborted || signal?.aborted) {
    throw new InstallerAbortError("codesign verification interrupted");
  }
  return result.exitCode === 0 && !result.timedOut;
}
async function bundleFingerprint(appPath, runner, fsOps, signal) {
  const plistPath = join3(appPath, "Contents", "Info.plist");
  const info = tryLstat(fsOps, plistPath);
  if (info === null || !info.isFile())
    return null;
  const result = await runner(["plutil", "-extract", "StitchWireBuildFingerprint", "raw", "-o", "-", plistPath], { timeoutMs: PLUTIL_TIMEOUT_MS, signal });
  if (result.aborted || signal?.aborted) {
    throw new InstallerAbortError("plutil interrupted");
  }
  if (result.exitCode !== 0 || result.timedOut)
    return null;
  const trimmed = result.stdout.trim();
  return trimmed.length > 0 ? trimmed : null;
}
async function stageMacosApp(params) {
  const { version, arch, source, sums, tmpDir, appDir, logger, runner, fsOps, signal } = params;
  const archiveName = `stitchwire-app-${version}.darwin-${arch}.tar.gz`;
  const wantApp = sums.get(archiveName);
  if (wantApp === undefined) {
    throw new ReleaseSetError(`SHA256SUMS does not list ${archiveName}`);
  }
  const appTar = join3(tmpDir, archiveName);
  logger.say(`downloading ${archiveName}\u2026`);
  const downloaded = await source.saveArtifact(archiveName, appTar);
  if (downloaded.sha256 !== wantApp) {
    throw new ReleaseSetError(`${archiveName} checksum mismatch (expected ${wantApp}, got ${downloaded.sha256}); existing installation untouched`);
  }
  const appExtract = join3(tmpDir, "app-extract.noindex");
  fsOps.mkdirSync(appExtract, { recursive: true, mode: 448 });
  const extracted = await runner(["tar", "-xzf", appTar, "-C", appExtract], {
    timeoutMs: TAR_EXTRACT_TIMEOUT_MS,
    signal
  });
  if (extracted.aborted || signal?.aborted) {
    throw new InstallerAbortError("tar extraction interrupted");
  }
  if (extracted.exitCode !== 0 || extracted.timedOut) {
    throw new InstallerError(`cannot extract ${archiveName}`);
  }
  const stagedApp = join3(appExtract, MACOS_APP_NAME);
  const stagedInfo = tryLstat(fsOps, stagedApp);
  if (stagedInfo === null || !stagedInfo.isDirectory()) {
    throw new InstallerError(`${archiveName} does not contain ${MACOS_APP_NAME}`);
  }
  const launcherPath = join3(stagedApp, "Contents", "MacOS", "stitchwire-launcher");
  const launcherInfo = tryLstat(fsOps, launcherPath);
  if (launcherInfo === null || !launcherInfo.isFile()) {
    throw new InstallerError("extracted StitchWire.app lacks executable stitchwire-launcher");
  }
  try {
    fsOps.accessSync(launcherPath, fsConstants3.R_OK | fsConstants3.X_OK);
  } catch (cause) {
    throw new InstallerError("extracted StitchWire.app lacks executable stitchwire-launcher", {
      cause
    });
  }
  const stagedSigned = await verifyCodesign(stagedApp, runner, signal);
  if (!stagedSigned) {
    throw new InstallerError("extracted StitchWire.app failed codesign verification");
  }
  const appDest = join3(appDir, MACOS_APP_NAME);
  const existingAppName = findAppEntry(appDir, MACOS_APP_NAME, fsOps);
  const appOrigPath = existingAppName === null ? null : join3(appDir, existingAppName);
  const wantFp = await bundleFingerprint(stagedApp, runner, fsOps, signal);
  const gotFp = existingAppName === MACOS_APP_NAME ? await bundleFingerprint(appDest, runner, fsOps, signal) : null;
  if (existingAppName === MACOS_APP_NAME && wantFp !== null && gotFp === wantFp && await verifyCodesign(appDest, runner, signal)) {
    logger.say(`${appDest}: already ${version} (unchanged)`);
    return { pending: false, appDest, appOrigPath, existingAppName, stagedApp };
  }
  return { pending: true, appDest, appOrigPath, existingAppName, stagedApp };
}
function tryRmdirEmpty(fsOps, targetPath) {
  try {
    fsOps.rmdirSync(targetPath);
  } catch {}
}
async function copyAppBesideDestination(params) {
  const {
    stagedApp,
    appDir,
    stagingRoot,
    suffix,
    runner,
    fsOps,
    signal,
    skipLaunchServices = false,
    onStageDirCreated
  } = params;
  fsOps.mkdirSync(appDir, { recursive: true });
  const stageParent = stagingRoot ?? appDir;
  if (stageParent !== appDir) {
    fsOps.mkdirSync(stageParent, { recursive: true, mode: 448 });
  }
  const appStageDir = join3(stageParent, `${MACOS_APP_NAME}.install.${suffix}.noindex`);
  fsOps.mkdirSync(appStageDir, { mode: 448 });
  onStageDirCreated?.(appStageDir);
  const stagedCopy = join3(appStageDir, MACOS_APP_NAME);
  try {
    const copied = await runner(["ditto", stagedApp, stagedCopy], {
      timeoutMs: DITTO_COPY_TIMEOUT_MS,
      signal
    });
    if (copied.aborted || signal?.aborted) {
      throw new InstallerAbortError("ditto staging interrupted");
    }
    if (copied.exitCode !== 0 || copied.timedOut) {
      throw new InstallerError("cannot stage StitchWire.app");
    }
    const verified = await verifyCodesign(stagedCopy, runner, signal);
    if (!verified) {
      throw new InstallerError("staged StitchWire.app failed codesign verification");
    }
    return appStageDir;
  } catch (err) {
    if (!skipLaunchServices && tryLstat(fsOps, stagedCopy) !== null) {
      await unregisterLaunchServicesPath({
        appPath: stagedCopy,
        runner,
        fsOps,
        bestEffort: true
      });
    }
    try {
      fsOps.rmSync(appStageDir, { recursive: true, force: true });
    } catch {}
    if (stageParent !== appDir) {
      tryRmdirEmpty(fsOps, stageParent);
      tryRmdirEmpty(fsOps, dirname2(stageParent));
    }
    throw err;
  }
}

// scripts/installer/install.ts
var fsConstants4 = nodeFs.constants;
var defaultFsOps = {
  lstatSync: nodeFs.lstatSync,
  statSync: nodeFs.statSync,
  fstatSync: nodeFs.fstatSync,
  openSync: nodeFs.openSync,
  readSync: nodeFs.readSync,
  writeSync: nodeFs.writeSync,
  fchmodSync: nodeFs.fchmodSync,
  fsyncSync: nodeFs.fsyncSync,
  closeSync: nodeFs.closeSync,
  mkdirSync: nodeFs.mkdirSync,
  mkdtempSync: nodeFs.mkdtempSync,
  readdirSync: nodeFs.readdirSync,
  readlinkSync: nodeFs.readlinkSync,
  realpathSync: nodeFs.realpathSync,
  symlinkSync: nodeFs.symlinkSync,
  linkSync: nodeFs.linkSync,
  renameSync: nodeFs.renameSync,
  rmdirSync: nodeFs.rmdirSync,
  rmSync: nodeFs.rmSync,
  accessSync: nodeFs.accessSync
};
function tryRemove(fsOps, path, recursive) {
  try {
    fsOps.rmSync(path, recursive ? { recursive: true, force: true } : { force: true });
  } catch {}
}
function formatOctalMode(mode) {
  return (mode & 4095).toString(8).padStart(4, "0");
}
function hashOpenFd(fd, fsOps) {
  const hash = createHash("sha256");
  const buf = Buffer.allocUnsafe(64 * 1024);
  while (true) {
    const n = fsOps.readSync(fd, buf, 0, buf.length, null);
    if (n === 0)
      break;
    hash.update(buf.subarray(0, n));
  }
  return hash.digest("hex");
}
function copyOpenFdExclusive(inFd, dstPath, mode, fsOps) {
  let outFd = null;
  let created = false;
  try {
    outFd = fsOps.openSync(dstPath, fsConstants4.O_WRONLY | fsConstants4.O_CREAT | fsConstants4.O_EXCL | fsConstants4.O_NOFOLLOW, 384);
    created = true;
    const buf = Buffer.allocUnsafe(64 * 1024);
    while (true) {
      const n = fsOps.readSync(inFd, buf, 0, buf.length, null);
      if (n === 0)
        break;
      let written = 0;
      while (written < n)
        written += fsOps.writeSync(outFd, buf, written, n - written);
    }
    fsOps.fchmodSync(outFd, mode);
    fsOps.fsyncSync(outFd);
  } catch (err) {
    if (outFd !== null) {
      try {
        fsOps.closeSync(outFd);
      } catch {}
      outFd = null;
    }
    if (created) {
      tryRemove(fsOps, dstPath, false);
    }
    throw err;
  } finally {
    if (outFd !== null)
      fsOps.closeSync(outFd);
  }
}
function writeExclusiveCopy(srcPath, dstPath, mode, fsOps) {
  const inFd = fsOps.openSync(srcPath, fsConstants4.O_RDONLY | fsConstants4.O_NOFOLLOW);
  try {
    copyOpenFdExclusive(inFd, dstPath, mode, fsOps);
  } finally {
    fsOps.closeSync(inFd);
  }
}
function backupExistingDestination(dest, prevPath, fsOps) {
  const info = tryLstat(fsOps, dest);
  if (info === null)
    return false;
  if (info.isSymbolicLink()) {
    fsOps.symlinkSync(fsOps.readlinkSync(dest), prevPath);
    return true;
  }
  if (!info.isFile())
    return false;
  let inFd;
  try {
    inFd = fsOps.openSync(dest, fsConstants4.O_RDONLY | fsConstants4.O_NOFOLLOW);
  } catch (err) {
    const code = errnoCode(err);
    if (code === "ENOENT")
      return false;
    if (code === "EACCES") {
      try {
        fsOps.linkSync(dest, prevPath);
        return true;
      } catch (linkErr) {
        throw new InstallerError(`cannot back up unreadable destination ${dest}`, {
          cause: linkErr
        });
      }
    }
    throw err;
  }
  try {
    copyOpenFdExclusive(inFd, prevPath, fsOps.fstatSync(inFd).mode & 4095, fsOps);
    return true;
  } finally {
    fsOps.closeSync(inFd);
  }
}
function inspectRegularFile(path, fsOps) {
  const info = tryLstat(fsOps, path);
  if (info === null || !info.isFile())
    return null;
  let fd;
  try {
    fd = fsOps.openSync(path, fsConstants4.O_RDONLY | fsConstants4.O_NOFOLLOW);
  } catch (err) {
    const code = errnoCode(err);
    if (code === "ENOENT" || code === "EACCES" || code === "ELOOP" || code === "ENOTDIR")
      return null;
    throw err;
  }
  try {
    const finfo = fsOps.fstatSync(fd);
    if (!finfo.isFile())
      return null;
    return { mode: finfo.mode & 4095, sha256: hashOpenFd(fd, fsOps) };
  } finally {
    fsOps.closeSync(fd);
  }
}
function checkDestSlots(dests, fsOps) {
  for (const dest of dests) {
    checkAncestorDirs(dest, fsOps);
    const info = tryLstat(fsOps, dest);
    if (info === null)
      continue;
    if (info.isDirectory()) {
      throw new InstallerError(`destination ${dest} is a directory; refusing to overwrite`);
    }
    if (info.isSymbolicLink()) {
      if (tryStat(fsOps, dest)?.isDirectory() === true) {
        throw new InstallerError(`destination ${dest} is a directory; refusing to overwrite`);
      }
    } else if (!info.isFile()) {
      throw new InstallerError(`destination ${dest} is not a regular file; refusing to overwrite`);
    }
  }
}
function verifyInstalledFiles(targets, fsOps) {
  for (const target of targets) {
    const info = tryLstat(fsOps, target.dest);
    if (info === null || !info.isFile()) {
      throw new InstallerError(`installed file ${target.dest} is missing or not a regular file`);
    }
    const gotMode = info.mode & 4095;
    if (gotMode !== target.mode) {
      throw new InstallerError(`installed file ${target.dest} has mode ${formatOctalMode(gotMode)}, expected ${formatOctalMode(target.mode)}`);
    }
    try {
      fsOps.accessSync(target.dest, target.executable ? fsConstants4.R_OK | fsConstants4.X_OK : fsConstants4.R_OK);
    } catch (cause) {
      throw new InstallerError(target.executable ? `installed runtime ${target.dest} is not readable and executable` : `installed file ${target.dest} is not readable`, { cause });
    }
    let fd;
    try {
      fd = fsOps.openSync(target.dest, fsConstants4.O_RDONLY | fsConstants4.O_NOFOLLOW);
    } catch (cause) {
      throw new InstallerError(`installed file ${target.dest} is missing or not a regular file`, { cause });
    }
    let gotSha;
    try {
      const finfo = fsOps.fstatSync(fd);
      if (!finfo.isFile()) {
        throw new InstallerError(`installed file ${target.dest} is missing or not a regular file`);
      }
      const fdMode = finfo.mode & 4095;
      if (fdMode !== target.mode) {
        throw new InstallerError(`installed file ${target.dest} has mode ${formatOctalMode(fdMode)}, expected ${formatOctalMode(target.mode)}`);
      }
      gotSha = hashOpenFd(fd, fsOps);
    } finally {
      fsOps.closeSync(fd);
    }
    if (gotSha !== target.wantSha) {
      throw new InstallerError(`installed file ${target.dest} checksum mismatch (expected ${target.wantSha}, got ${gotSha})`);
    }
  }
}

// scripts/installer/lock.ts
import { createHash as createHash2 } from "crypto";
import {
  linkSync,
  mkdirSync,
  readFileSync,
  renameSync,
  rmdirSync,
  unlinkSync,
  writeFileSync
} from "fs";
import { dirname as dirname3, join as join4 } from "path";
var LOCK_FILE = ".stitchwire-install.lock";
var MAX_TAKEOVERS = 3;
function startedAt(pid) {
  try {
    const shown = Bun.spawnSync(["ps", "-o", "lstart=", "-p", String(pid)], {
      env: { PATH: "/usr/bin:/bin", LC_ALL: "C", TZ: "UTC" },
      stdout: "pipe",
      stderr: "ignore"
    });
    return shown.exitCode === 0 ? shown.stdout.toString().trim() : "";
  } catch {
    return "";
  }
}
function parseOwner(text) {
  try {
    const value = JSON.parse(text);
    if (typeof value !== "object" || value === null)
      return null;
    const pid = Reflect.get(value, "pid");
    const started = Reflect.get(value, "started");
    return Number.isSafeInteger(pid) && Number(pid) > 0 && typeof started === "string" ? { pid: Number(pid), started } : null;
  } catch {
    return null;
  }
}
function isAlive(owner) {
  try {
    process.kill(owner.pid, 0);
  } catch (error) {
    if (error instanceof Error && Reflect.get(error, "code") === "ESRCH")
      return false;
  }
  const started = startedAt(owner.pid);
  return owner.started === "" || started === "" || started === owner.started;
}
function readText(path) {
  try {
    return readFileSync(path, "utf8");
  } catch (error) {
    if (error instanceof Error && Reflect.get(error, "code") === "ENOENT")
      return null;
    throw error;
  }
}
var detailOf = (error) => error instanceof Error ? error.message : String(error);
function removeQuietly(path) {
  try {
    unlinkSync(path);
  } catch {}
}
function linkExclusively(source, path) {
  try {
    linkSync(source, path);
    return true;
  } catch (error) {
    if (error instanceof Error && Reflect.get(error, "code") === "EEXIST")
      return false;
    throw error;
  }
}
function removeCreated(created, prefix) {
  if (created === undefined)
    return;
  for (let path = prefix;path.startsWith(created); path = dirname3(path)) {
    try {
      rmdirSync(path);
    } catch {
      return;
    }
  }
}
function hold(path, mine, prefix, depth = 0) {
  if (linkExclusively(mine, path))
    return;
  const seen = readText(path);
  if (seen === null || depth === MAX_TAKEOVERS)
    throw new RefusalError(`another installation into ${prefix} is starting`);
  const owner = parseOwner(seen);
  if (owner === null)
    throw new RefusalError(`${path} is not an installer's lock; remove it to continue`);
  if (isAlive(owner))
    throw new RefusalError(`another installation into ${prefix} is running (pid ${owner.pid})`);
  const digest = createHash2("sha256").update(seen).digest("hex").slice(0, 16);
  const claim = join4(prefix, `${LOCK_FILE}.claim.${digest}`);
  hold(claim, mine, prefix, depth + 1);
  try {
    if (readText(path) !== seen)
      throw new RefusalError(`another installation into ${prefix} is starting`);
    const next = `${mine}.${depth}`;
    linkSync(mine, next);
    renameSync(next, path);
  } finally {
    removeQuietly(claim);
  }
}
function acquireInstallLock(prefix, suffix) {
  const lock = join4(prefix, LOCK_FILE);
  const mine = join4(prefix, `${LOCK_FILE}.${suffix}`);
  let created;
  try {
    created = mkdirSync(prefix, { recursive: true });
  } catch (cause) {
    throw new InstallerError(`cannot create the installation prefix ${prefix}: ${detailOf(cause)}`, {
      cause
    });
  }
  const text = JSON.stringify({
    pid: process.pid,
    started: startedAt(process.pid),
    run: suffix
  });
  let held = false;
  try {
    writeFileSync(mine, text, { flag: "wx", mode: 384 });
    hold(lock, mine, prefix);
    held = true;
  } catch (error) {
    if (error instanceof InstallerError)
      throw error;
    throw new InstallerError(`cannot lock the installation prefix ${prefix}: ${detailOf(error)}`, {
      cause: error
    });
  } finally {
    removeQuietly(mine);
    if (!held)
      removeCreated(created, prefix);
  }
  return () => {
    if (readText(lock) === text)
      removeQuietly(lock);
    removeCreated(created, prefix);
  };
}

// scripts/installer/phase2.ts
import { dirname as dirname4, join as join5 } from "path";
async function performPhase2Swap(params) {
  const {
    targets,
    pendingIndices,
    destPaths,
    stagedAppState,
    withMacosApp,
    appDir,
    home,
    skipLaunchServices,
    appStaging,
    tx,
    fsOps,
    runner,
    confirm,
    signal
  } = params;
  const appPending = stagedAppState?.pending === true;
  checkDestSlots(destPaths, fsOps);
  if (withMacosApp)
    checkAppSlot(appDir, fsOps);
  for (const index of pendingIndices) {
    const target = targets[index];
    const paths = tx.targets[index];
    if (target === undefined || paths === undefined)
      continue;
    fsOps.mkdirSync(dirname4(target.dest), { recursive: true });
    writeExclusiveCopy(target.staged, paths.installPath, target.mode, fsOps);
    backupExistingDestination(target.dest, paths.prevPath, fsOps);
  }
  if (appPending && stagedAppState !== null) {
    const appStagingRoot = resolveInstallerAppStagingRoot(appDir, fsOps, {
      home,
      ...appStaging
    });
    tx.appStagingRoot = appStagingRoot !== appDir ? appStagingRoot : null;
    tx.appStageDir = await copyAppBesideDestination({
      stagedApp: stagedAppState.stagedApp,
      appDir,
      stagingRoot: appStagingRoot,
      suffix: tx.suffix,
      runner,
      fsOps,
      signal,
      skipLaunchServices,
      onStageDirCreated(stageDir) {
        tx.appStageDir = stageDir;
      }
    });
    if (stagedAppState.appOrigPath !== null && tryLstat(fsOps, stagedAppState.appOrigPath)?.isDirectory()) {
      tx.appPrev = join5(appStagingRoot, `${MACOS_APP_NAME}.prev.${tx.suffix}.noindex`);
    }
  }
  checkDestSlots(destPaths, fsOps);
  if (withMacosApp)
    checkAppSlot(appDir, fsOps);
  throwIfAborted(signal);
  if (appPending && !skipLaunchServices && stagedAppState !== null && stagedAppState.appOrigPath !== null && tryLstat(fsOps, stagedAppState.appOrigPath)?.isDirectory()) {
    tx.appUnregisteredPath = stagedAppState.appOrigPath;
    await unregisterLaunchServicesPath({
      appPath: stagedAppState.appOrigPath,
      runner,
      fsOps,
      signal
    });
  }
  tx.replacing = true;
  for (const index of pendingIndices) {
    const target = targets[index];
    const paths = tx.targets[index];
    if (target === undefined || paths === undefined)
      continue;
    const destInfo = tryLstat(fsOps, target.dest);
    if (destInfo !== null && (destInfo.isDirectory() || destInfo.isSymbolicLink() && tryStat(fsOps, target.dest)?.isDirectory() === true)) {
      throw new InstallerError(`destination ${target.dest} is a directory; refusing to overwrite`);
    }
    tx.replacedIndices.push(index);
    fsOps.renameSync(paths.installPath, target.dest);
  }
  if (appPending && stagedAppState !== null && tx.appStageDir !== null) {
    if (stagedAppState.appOrigPath !== null && tx.appPrev !== null && tryLstat(fsOps, stagedAppState.appOrigPath)?.isDirectory()) {
      fsOps.renameSync(stagedAppState.appOrigPath, tx.appPrev);
      tx.appBackedUp = true;
    }
    throwIfAborted(signal);
    tx.appReplaced = true;
    fsOps.renameSync(join5(tx.appStageDir, MACOS_APP_NAME), stagedAppState.appDest);
    const postSwapSigned = await verifyCodesign(stagedAppState.appDest, runner, signal);
    throwIfAborted(signal);
    if (!postSwapSigned) {
      throw new InstallerError("installed StitchWire.app failed post-swap codesign verification");
    }
    if (findAppEntry(appDir, MACOS_APP_NAME, fsOps) !== MACOS_APP_NAME) {
      throw new InstallerError("installed bundle directory casing is not StitchWire.app");
    }
  }
  verifyInstalledFiles(targets, fsOps);
  throwIfAborted(signal);
  await confirm();
  throwIfAborted(signal);
  if (appPending && !skipLaunchServices && tx.appPrev !== null && tryLstat(fsOps, tx.appPrev)?.isDirectory()) {
    await unregisterLaunchServicesPath({
      appPath: tx.appPrev,
      runner,
      fsOps,
      signal
    });
  }
  tx.commit();
}

// scripts/installer/services.ts
import { readFileSync as readFileSync2 } from "fs";
var QUERY_TIMEOUT_MS = 15000;
var RESTART_TIMEOUT_MS = 60000;
var CONFIRM_DEADLINE_MS = 60000;
var CONFIRM_INTERVAL_MS = 1000;
function roleOf(commandLine, runtime) {
  for (const [verb, role] of [
    ["agent", "node"],
    ["broker", "broker"]
  ]) {
    if (` ${commandLine} `.includes(` ${runtime} ${verb} `))
      return role;
  }
  return null;
}
async function systemdServices(runtime, query) {
  const found = [];
  for (const scope of [[], ["--user"]]) {
    const shown = await query([
      "systemctl",
      ...scope,
      "show",
      "--property=Id,ActiveState,ExecStart",
      "--no-pager",
      "*.service"
    ]);
    for (const block of shown.split(`

`)) {
      const properties = new Map(block.split(`
`).map((line) => {
        const at = line.indexOf("=");
        return [line.slice(0, at), line.slice(at + 1)];
      }));
      const name = properties.get("Id");
      const role = roleOf(properties.get("ExecStart") ?? "", runtime);
      const state = properties.get("ActiveState");
      if (name === undefined || role === null || state !== "active" && state !== "activating")
        continue;
      if (runsInsideUnit(name))
        refuseInside(name);
      found.push({
        name,
        role,
        restart: ["systemctl", ...scope, "--no-ask-password", "restart", name]
      });
    }
  }
  return found;
}
function runsInsideUnit(unit) {
  try {
    return readFileSync2("/proc/self/cgroup", "utf8").split(/[/\n]/).includes(unit);
  } catch {
    return false;
  }
}
function refuseInside(name) {
  throw new RefusalError(`this installer runs inside ${name}, which the upgrade restarts: run it from a terminal or over SSH`);
}
async function launchdServices(runtime, query, uid) {
  const processes = new Map;
  for (const line of (await query(["ps", "-axww", "-o", "pid=,ppid=,command="])).split(`
`)) {
    const match = /^\s*(\d+)\s+(\d+)\s+(.*)$/.exec(line);
    if (match)
      processes.set(Number(match[1]), {
        parent: Number(match[2]),
        command: match[3] ?? ""
      });
  }
  const ancestors = new Set;
  for (let pid = process.pid;pid > 1 && !ancestors.has(pid); pid = processes.get(pid)?.parent ?? 0)
    ancestors.add(pid);
  const roles = new Map;
  for (const [pid, { command }] of processes) {
    const role = roleOf(command, runtime);
    if (role !== null)
      roles.set(pid, role);
  }
  if (roles.size === 0)
    return [];
  const found = [];
  for (const line of (await query(["launchctl", "list"])).split(`
`)) {
    const [pid, , label] = line.split("\t");
    const role = roles.get(Number(pid));
    if (label === undefined || role === undefined)
      continue;
    if (ancestors.has(Number(pid)))
      refuseInside(label);
    const domain = uid === 0 ? "system" : `gui/${uid}`;
    found.push({
      name: label,
      role,
      restart: ["launchctl", "kickstart", "-k", `${domain}/${label}`]
    });
  }
  return found;
}
async function findServices(params) {
  const { platform, runtime, runner, signal } = params;
  const query = async (argv) => {
    try {
      const shown = await runner(argv, { timeoutMs: QUERY_TIMEOUT_MS, signal });
      return shown.exitCode === 0 ? shown.stdout : "";
    } catch {
      return "";
    } finally {
      throwIfAborted(signal);
    }
  };
  const found = platform === "linux" ? await systemdServices(runtime, query) : await launchdServices(runtime, query, process.getuid?.() ?? 0);
  return found.sort((left, right) => Number(right.role === "broker") - Number(left.role === "broker"));
}
async function restartService(service, runner, signal) {
  const restarted = await runner(service.restart, {
    timeoutMs: RESTART_TIMEOUT_MS,
    signal
  });
  throwIfAborted(signal);
  if (restarted.exitCode !== 0 || restarted.timedOut) {
    const detail = restarted.stderr.trim().split(`
`).at(-1);
    throw new InstallerError(`cannot restart ${service.name}${detail ? `: ${detail}` : ""}`);
  }
}
function unconfirmed(params) {
  const { services, before, now, version } = params;
  for (const { name, role } of services) {
    const was = before.daemons.find((daemon) => daemon.role === role);
    if (was === undefined)
      continue;
    const is = now?.daemons.find((daemon) => daemon.role === role);
    if (is === undefined || !is.running)
      return `${name} does not answer`;
    if (is.version !== version)
      return `${name} still runs ${is.version ?? "an unknown version"}`;
    if (was.connected === true && is.connected !== true)
      return `${name} did not reconnect to a broker`;
  }
  return null;
}
async function confirmServices(params) {
  const { services, before, version, read, logger, signal } = params;
  const deadline = Date.now() + (params.deadlineMs ?? CONFIRM_DEADLINE_MS);
  while (true) {
    const reason = unconfirmed({ services, before, now: await read(), version });
    throwIfAborted(signal);
    if (reason === null)
      break;
    if (Date.now() >= deadline)
      throw new InstallerError(`the upgrade to ${version} did not hold: ${reason}`);
    await Bun.sleep(CONFIRM_INTERVAL_MS);
  }
  for (const { name } of services)
    logger.say(`${name}: restarted, runs ${version}`);
}

// scripts/installer/source.ts
import { createHash as createHash4 } from "crypto";
import {
  closeSync as closeSync2,
  constants as fsConstants6,
  fstatSync,
  fsyncSync as fsyncSync2,
  openSync as openSync2,
  readSync,
  unlinkSync as unlinkSync3,
  writeSync as writeSync2
} from "fs";
import { join as join6, resolve as resolve2 } from "path";

// scripts/installer/transport.ts
import { createHash as createHash3, X509Certificate } from "crypto";
import {
  closeSync,
  constants as fsConstants5,
  fsyncSync,
  openSync,
  readFileSync as readFileSync3,
  statSync,
  unlinkSync as unlinkSync2,
  writeSync
} from "fs";
var MAX_REDIRECTS = 10;
var METADATA_TIMEOUT_MS = 30000;
var ARTIFACT_TIMEOUT_MS = 300000;
var MAX_METADATA_BYTES = 1 * 1024 * 1024;
var MAX_ARTIFACT_BYTES = 256 * 1024 * 1024;
var REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
var IPV4_LOOPBACK_PATTERN = /^127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/;
var CERT_BEGIN_MARKER = "-----BEGIN CERTIFICATE-----";
var CERT_END_MARKER = "-----END CERTIFICATE-----";
var CERT_PEM_BLOCK_PATTERN = /-----BEGIN CERTIFICATE-----[\r\n]+[A-Za-z0-9+/=\r\n]+-----END CERTIFICATE-----/g;
function isLoopbackHost(hostname) {
  if (hostname === "localhost" || hostname === "[::1]")
    return true;
  const match = IPV4_LOOPBACK_PATTERN.exec(hostname);
  if (!match)
    return false;
  return match.slice(1).every((part) => {
    const octet = Number(part);
    return Number.isInteger(octet) && octet >= 0 && octet <= 255;
  });
}
function validateReleaseBase(rawBase) {
  let url;
  try {
    url = new URL(rawBase);
  } catch (cause) {
    throw new InstallerError("STITCHWIRE_RELEASE_BASE must be an https:// URL (http:// on loopback only)", {
      cause
    });
  }
  if (url.username !== "" || url.password !== "") {
    throw new InstallerError("STITCHWIRE_RELEASE_BASE must not carry credentials");
  }
  if (rawBase.includes("?") || rawBase.includes("#") || url.href.includes("?") || url.href.includes("#") || url.search !== "" || url.hash !== "") {
    throw new InstallerError("STITCHWIRE_RELEASE_BASE must not include a query string or fragment");
  }
  if (url.protocol === "https:") {
    return url.href.replace(/\/+$/, "");
  }
  if (url.protocol === "http:") {
    if (isLoopbackHost(url.hostname)) {
      return url.href.replace(/\/+$/, "");
    }
    throw new InstallerError("plain http:// is refused outside loopback (127.0.0.0/8, ::1, localhost); use an https:// STITCHWIRE_RELEASE_BASE");
  }
  throw new InstallerError("STITCHWIRE_RELEASE_BASE must be an https:// URL (http:// on loopback only)");
}
function resolveReleaseBase(params) {
  if (params.releaseBase !== null) {
    return validateReleaseBase(params.releaseBase);
  }
  if (params.pinnedVersion !== null) {
    return `https://github.com/${params.repo}/releases/download/v${params.pinnedVersion}`;
  }
  return `https://github.com/${params.repo}/releases/latest/download`;
}
function loadCustomCa(curlCaBundlePath) {
  if (curlCaBundlePath === null)
    return;
  let isRegularFile = false;
  try {
    isRegularFile = statSync(curlCaBundlePath).isFile();
  } catch (cause) {
    throw new InstallerError(`cannot read CURL_CA_BUNDLE (${curlCaBundlePath})`, {
      cause
    });
  }
  if (!isRegularFile) {
    throw new InstallerError(`CURL_CA_BUNDLE (${curlCaBundlePath}) is not a regular file`);
  }
  let pem;
  try {
    pem = readFileSync3(curlCaBundlePath, "utf8");
  } catch (cause) {
    throw new InstallerError(`cannot read CURL_CA_BUNDLE (${curlCaBundlePath})`, {
      cause
    });
  }
  const blocks = pem.match(CERT_PEM_BLOCK_PATTERN) ?? [];
  const beginCount = pem.split(CERT_BEGIN_MARKER).length - 1;
  const endCount = pem.split(CERT_END_MARKER).length - 1;
  if (blocks.length === 0 || beginCount !== blocks.length || endCount !== blocks.length) {
    throw new InstallerError(`CURL_CA_BUNDLE (${curlCaBundlePath}) does not contain a valid PEM certificate`);
  }
  for (const block of blocks) {
    try {
      new X509Certificate(block);
    } catch (cause) {
      throw new InstallerError(`CURL_CA_BUNDLE (${curlCaBundlePath}) contains an invalid X.509 certificate`, {
        cause
      });
    }
  }
  return blocks.join(`
`);
}
function combineSignals(timeoutMs, shutdownSignal) {
  const timeoutSignal = AbortSignal.timeout(timeoutMs);
  return shutdownSignal ? AbortSignal.any([timeoutSignal, shutdownSignal]) : timeoutSignal;
}
var LOCAL_SYSCALLS = new Set(["open", "write", "fsync", "close"]);
function classifyFetchFailure(initialUrl, err, shutdownSignal) {
  if (shutdownSignal?.aborted) {
    return new InstallerAbortError("download interrupted", {
      cause: shutdownSignal.reason
    });
  }
  if (err instanceof InstallerError || err instanceof InstallerAbortError)
    return err;
  const detail = err instanceof Error ? err.message : String(err);
  if (err instanceof Error && LOCAL_SYSCALLS.has(String(Reflect.get(err, "syscall"))))
    return new InstallerError(`cannot store ${initialUrl}: ${detail}`, { cause: err });
  return new ReleaseSetError(`cannot fetch ${initialUrl}: ${detail}`, { cause: err });
}
async function cancelBodySafely(body) {
  if (body === null)
    return;
  try {
    await body.cancel();
  } catch {}
}
async function openResponse(initialUrl, timeoutMs, options) {
  const fetchFn = options.fetchImpl ?? fetch;
  const combinedSignal = combineSignals(timeoutMs, options.signal);
  let currentUrl;
  try {
    currentUrl = new URL(initialUrl);
  } catch (cause) {
    throw new ReleaseSetError(`cannot fetch ${initialUrl}: invalid URL`, { cause });
  }
  for (let redirects = 0;; redirects += 1) {
    if (options.signal?.aborted) {
      throw new InstallerAbortError("download interrupted", {
        cause: options.signal.reason
      });
    }
    let response;
    try {
      const init = {
        method: "GET",
        redirect: "manual",
        signal: combinedSignal,
        ...options.caPem !== undefined ? { tls: { ca: options.caPem } } : {}
      };
      response = await fetchFn(currentUrl.href, init);
    } catch (err) {
      throw classifyFetchFailure(initialUrl, err, options.signal);
    }
    if (REDIRECT_STATUSES.has(response.status)) {
      await cancelBodySafely(response.body);
      if (redirects >= MAX_REDIRECTS) {
        throw new ReleaseSetError(`cannot fetch ${initialUrl}: too many redirects (limit ${MAX_REDIRECTS})`);
      }
      const location = response.headers.get("location");
      if (!location) {
        throw new ReleaseSetError(`cannot fetch ${initialUrl}: redirect ${response.status} missing Location header`);
      }
      let nextUrl;
      try {
        nextUrl = new URL(location, currentUrl);
      } catch (cause) {
        throw new ReleaseSetError(`cannot fetch ${initialUrl}: invalid redirect Location '${location}'`, {
          cause
        });
      }
      if (nextUrl.username !== "" || nextUrl.password !== "") {
        throw new ReleaseSetError(`cannot fetch ${initialUrl}: redirect target must not carry credentials`);
      }
      if (nextUrl.protocol !== "https:") {
        const proto = nextUrl.protocol.replace(/:$/, "");
        throw new ReleaseSetError(`cannot fetch ${initialUrl}: redirect to protocol "${proto}" is not supported (redirects must use https)`);
      }
      currentUrl = nextUrl;
      continue;
    }
    if (!response.ok) {
      await cancelBodySafely(response.body);
      throw new ReleaseSetError(`cannot fetch ${initialUrl}: HTTP ${response.status}`);
    }
    return { response, combinedSignal };
  }
}
async function checkDeclaredLengthOrCancel(initialUrl, response, maxBytes) {
  const header = response.headers.get("content-length");
  if (header === null)
    return;
  const declared = Number(header);
  if (Number.isFinite(declared) && declared > maxBytes) {
    await cancelBodySafely(response.body);
    throw new ReleaseSetError(`cannot fetch ${initialUrl}: response exceeds maximum size of ${maxBytes} bytes`);
  }
}
function throwIfSignalAborted(initialUrl, combinedSignal, shutdownSignal) {
  if (shutdownSignal?.aborted) {
    throw new InstallerAbortError("download interrupted", {
      cause: shutdownSignal.reason
    });
  }
  if (combinedSignal.aborted) {
    throw classifyFetchFailure(initialUrl, combinedSignal.reason ?? new Error("request timed out"), shutdownSignal);
  }
}
async function fetchBytes(url, options = {}) {
  const timeoutMs = options.metadataTimeoutMs ?? METADATA_TIMEOUT_MS;
  const maxBytes = options.maxMetadataBytes ?? MAX_METADATA_BYTES;
  const { response, combinedSignal } = await openResponse(url, timeoutMs, options);
  await checkDeclaredLengthOrCancel(url, response, maxBytes);
  if (response.body === null) {
    return new Uint8Array(0);
  }
  const reader = response.body.getReader();
  const onAbort = () => {
    reader.cancel().catch(() => {
      return;
    });
  };
  if (combinedSignal.aborted) {
    onAbort();
  } else {
    combinedSignal.addEventListener("abort", onAbort, { once: true });
  }
  const chunks = [];
  let total = 0;
  try {
    while (true) {
      throwIfSignalAborted(url, combinedSignal, options.signal);
      const { done, value } = await reader.read();
      throwIfSignalAborted(url, combinedSignal, options.signal);
      if (done)
        break;
      if (value.byteLength === 0)
        continue;
      total += value.byteLength;
      if (total > maxBytes) {
        throw new ReleaseSetError(`cannot fetch ${url}: response exceeds maximum size of ${maxBytes} bytes`);
      }
      chunks.push(value);
    }
  } catch (err) {
    await reader.cancel().catch(() => {
      return;
    });
    throw classifyFetchFailure(url, err, options.signal);
  } finally {
    combinedSignal.removeEventListener("abort", onAbort);
    reader.releaseLock();
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}
async function fetchToFile(url, destPath, options = {}) {
  const timeoutMs = options.artifactTimeoutMs ?? ARTIFACT_TIMEOUT_MS;
  const maxBytes = options.maxArtifactBytes ?? MAX_ARTIFACT_BYTES;
  const { response, combinedSignal } = await openResponse(url, timeoutMs, options);
  await checkDeclaredLengthOrCancel(url, response, maxBytes);
  let fd;
  try {
    fd = openSync(destPath, fsConstants5.O_WRONLY | fsConstants5.O_CREAT | fsConstants5.O_EXCL | fsConstants5.O_NOFOLLOW, 384);
  } catch (err) {
    await cancelBodySafely(response.body);
    throw classifyFetchFailure(url, err, options.signal);
  }
  const hash = createHash3("sha256");
  let total = 0;
  let closed = false;
  try {
    if (response.body !== null) {
      const reader = response.body.getReader();
      const onAbort = () => {
        reader.cancel().catch(() => {
          return;
        });
      };
      if (combinedSignal.aborted) {
        onAbort();
      } else {
        combinedSignal.addEventListener("abort", onAbort, { once: true });
      }
      try {
        while (true) {
          throwIfSignalAborted(url, combinedSignal, options.signal);
          const { done, value } = await reader.read();
          throwIfSignalAborted(url, combinedSignal, options.signal);
          if (done)
            break;
          if (value.byteLength === 0)
            continue;
          total += value.byteLength;
          if (total > maxBytes) {
            throw new ReleaseSetError(`cannot fetch ${url}: response exceeds maximum size of ${maxBytes} bytes`);
          }
          hash.update(value);
          let written = 0;
          while (written < value.byteLength) {
            written += writeSync(fd, value, written, value.byteLength - written);
          }
        }
      } catch (err) {
        await reader.cancel().catch(() => {
          return;
        });
        throw err;
      } finally {
        combinedSignal.removeEventListener("abort", onAbort);
        reader.releaseLock();
      }
    }
    fsyncSync(fd);
    closeSync(fd);
    closed = true;
    return { bytes: total, sha256: hash.digest("hex") };
  } catch (err) {
    if (!closed) {
      try {
        closeSync(fd);
      } catch {}
    }
    try {
      unlinkSync2(destPath);
    } catch {}
    throw classifyFetchFailure(url, err, options.signal);
  }
}

// scripts/installer/source.ts
function networkSource(baseUrl, transport) {
  return {
    origin: baseUrl,
    readMetadata: (name) => fetchBytes(`${baseUrl}/${name}`, transport),
    saveArtifact: (name, dest) => fetchToFile(`${baseUrl}/${name}`, dest, transport),
    verifyListed: async () => {}
  };
}
var FILE_NAME_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;
var CHUNK_BYTES = 1024 * 1024;
function openMember(folder, name, maxBytes) {
  if (!FILE_NAME_PATTERN.test(name))
    throw new ReleaseSetError(`release file name '${name}' is not a plain name`);
  const path = join6(folder, name);
  let fd;
  try {
    fd = openSync2(path, fsConstants6.O_RDONLY | fsConstants6.O_NOFOLLOW);
  } catch (cause) {
    throw new ReleaseSetError(`${path} cannot be opened as a regular file`, { cause });
  }
  const stat = fstatSync(fd);
  if (!stat.isFile()) {
    closeSync2(fd);
    throw new ReleaseSetError(`${path} is not a regular file`);
  }
  if (stat.size > maxBytes) {
    closeSync2(fd);
    throw new ReleaseSetError(`${path} exceeds the maximum size of ${maxBytes} bytes`);
  }
  return { fd, size: stat.size };
}
function folderSource(folder, signal) {
  const root = resolve2(folder);
  const checkAbort = () => {
    if (signal?.aborted)
      throw new InstallerAbortError("copy interrupted", { cause: signal.reason });
  };
  return {
    origin: root,
    async readMetadata(name) {
      checkAbort();
      const { fd, size } = openMember(root, name, MAX_METADATA_BYTES);
      try {
        const bytes = new Uint8Array(size);
        let offset = 0;
        while (offset < size) {
          const read = readSync(fd, bytes, offset, size - offset, offset);
          if (read === 0)
            break;
          offset += read;
        }
        if (offset !== size)
          throw new ReleaseSetError(`${join6(root, name)} changed while it was read`);
        return bytes;
      } finally {
        closeSync2(fd);
      }
    },
    async verifyListed(sums) {
      for (const [name, wanted] of sums) {
        const { fd, size } = openMember(root, name, MAX_ARTIFACT_BYTES);
        try {
          const hash = createHash4("sha256");
          const buffer = new Uint8Array(CHUNK_BYTES);
          let total = 0;
          while (total < size) {
            checkAbort();
            const read = readSync(fd, buffer, 0, buffer.byteLength, total);
            if (read === 0)
              break;
            total += read;
            hash.update(buffer.subarray(0, read));
          }
          const got = hash.digest("hex");
          if (got !== wanted)
            throw new ReleaseSetError(`${name} checksum mismatch (expected ${wanted}, got ${got})`);
        } finally {
          closeSync2(fd);
        }
      }
    },
    async saveArtifact(name, dest) {
      checkAbort();
      const { fd, size } = openMember(root, name, MAX_ARTIFACT_BYTES);
      let out = null;
      try {
        out = openSync2(dest, fsConstants6.O_WRONLY | fsConstants6.O_CREAT | fsConstants6.O_EXCL | fsConstants6.O_NOFOLLOW, 384);
        const hash = createHash4("sha256");
        const buffer = new Uint8Array(CHUNK_BYTES);
        let total = 0;
        while (true) {
          checkAbort();
          const read = readSync(fd, buffer, 0, buffer.byteLength, total);
          if (read === 0)
            break;
          total += read;
          if (total > MAX_ARTIFACT_BYTES)
            throw new ReleaseSetError(`${join6(root, name)} exceeds the maximum size of ${MAX_ARTIFACT_BYTES} bytes`);
          const chunk = buffer.subarray(0, read);
          hash.update(chunk);
          let written = 0;
          while (written < read)
            written += writeSync2(out, chunk, written, read - written);
        }
        if (total !== size)
          throw new ReleaseSetError(`${join6(root, name)} changed while it was copied`);
        fsyncSync2(out);
        closeSync2(out);
        out = null;
        return { bytes: total, sha256: hash.digest("hex") };
      } catch (error) {
        if (out !== null) {
          try {
            closeSync2(out);
          } catch {}
          try {
            unlinkSync3(dest);
          } catch {}
        }
        throw error;
      } finally {
        closeSync2(fd);
      }
    }
  };
}

// scripts/installer/transaction.ts
import { randomBytes } from "crypto";
import { dirname as dirname5 } from "path";
function tryRemoveDirIfEmpty(fsOps, path) {
  try {
    fsOps.rmdirSync(path);
  } catch {}
}
function tryRemove2(fsOps, path, recursive) {
  try {
    fsOps.rmSync(path, recursive ? { recursive: true, force: true } : { force: true });
  } catch {}
}
function tryMoveAndConfirmGone(fsOps, src, dst) {
  try {
    fsOps.renameSync(src, dst);
    return tryLstat(fsOps, src) === null;
  } catch {
    return false;
  }
}
function tryRemoveAndConfirmGone(fsOps, path, recursive) {
  try {
    fsOps.rmSync(path, recursive ? { recursive: true, force: true } : { force: true });
    return tryLstat(fsOps, path) === null;
  } catch {
    return false;
  }
}

class InstallTransaction {
  suffix;
  tmpDir = null;
  targets = [];
  replacing = false;
  replacedIndices = [];
  appDest = null;
  appOrigPath = null;
  appStagingRoot = null;
  appStageDir = null;
  appPrev = null;
  appUnregisteredPath = null;
  appBackedUp = false;
  appReplaced = false;
  rollbackFailed = false;
  failedTargets = [];
  keptBackups = new Set;
  finalized = false;
  rollingBack = false;
  fsOps;
  constructor(fsOps = defaultFsOps, suffix = randomBytes(8).toString("hex")) {
    this.fsOps = fsOps;
    this.suffix = suffix;
  }
  recordFailedTarget(path) {
    if (!this.failedTargets.includes(path))
      this.failedTargets.push(path);
  }
  commit() {
    if (this.finalized)
      return;
    this.replacing = false;
    this.appUnregisteredPath = null;
    this.cleanupStagingSync();
    this.finalized = true;
  }
  rollbackAndCleanupSync(writeErr) {
    if (this.finalized || this.rollingBack)
      return;
    this.rollingBack = true;
    const wasReplacing = this.replacing;
    try {
      if (wasReplacing)
        this.restorePreviousSync();
      this.cleanupStagingSync();
      if (wasReplacing)
        this.emitRollbackReport(writeErr);
    } finally {
      this.replacing = false;
      this.rollingBack = false;
      this.finalized = true;
    }
  }
  emitRollbackReport(writeErr) {
    if (!this.rollbackFailed) {
      writeErr("stitchwire-install: the previous installation was put back");
      return;
    }
    writeErr("stitchwire-install: error: stopped while replacing files; rollback did not complete and the installation may be incomplete");
    for (const target of this.failedTargets) {
      writeErr(`stitchwire-install: error: rollback failed for target: ${target}`);
    }
    for (const backup of this.keptBackups) {
      writeErr(`stitchwire-install: error: backup preserved for manual recovery: ${backup}`);
    }
  }
  restorePreviousSync() {
    for (const index of this.replacedIndices) {
      const target = this.targets[index];
      if (target === undefined)
        continue;
      try {
        const prevInfo = tryLstat(this.fsOps, target.prevPath);
        if (prevInfo !== null && (prevInfo.isFile() || prevInfo.isSymbolicLink())) {
          if (!tryMoveAndConfirmGone(this.fsOps, target.prevPath, target.dest)) {
            this.rollbackFailed = true;
            this.recordFailedTarget(target.dest);
            this.keptBackups.add(target.prevPath);
          }
        } else if (tryLstat(this.fsOps, target.dest) !== null) {
          if (!tryRemoveAndConfirmGone(this.fsOps, target.dest, false)) {
            this.rollbackFailed = true;
            this.recordFailedTarget(target.dest);
          }
        }
      } catch {
        this.rollbackFailed = true;
        this.recordFailedTarget(target.dest);
        this.keptBackups.add(target.prevPath);
      }
    }
    let appPrevTriggered = false;
    if (this.appPrev !== null) {
      try {
        appPrevTriggered = tryLstat(this.fsOps, this.appPrev)?.isDirectory() === true;
      } catch {
        appPrevTriggered = true;
      }
    }
    if (this.appReplaced || this.appBackedUp || appPrevTriggered) {
      this.restoreAppSync();
    }
  }
  restoreAppSync() {
    const appTarget = this.appOrigPath ?? this.appDest;
    let appDestClear = true;
    if (this.appReplaced && this.appDest !== null) {
      let destFailed = false;
      try {
        if (tryLstat(this.fsOps, this.appDest) !== null) {
          destFailed = !tryRemoveAndConfirmGone(this.fsOps, this.appDest, true);
        }
      } catch {
        destFailed = true;
      }
      if (destFailed) {
        this.rollbackFailed = true;
        appDestClear = false;
        this.recordFailedTarget(this.appDest);
        if (this.appPrev !== null) {
          let keepPrev = true;
          try {
            keepPrev = tryLstat(this.fsOps, this.appPrev)?.isDirectory() === true;
          } catch {
            keepPrev = true;
          }
          if (keepPrev)
            this.keptBackups.add(this.appPrev);
        }
      }
    }
    if (!appDestClear || this.appPrev === null || appTarget === null || this.appDest === null) {
      return;
    }
    let prevIsDir = false;
    try {
      prevIsDir = tryLstat(this.fsOps, this.appPrev)?.isDirectory() === true;
    } catch {
      this.rollbackFailed = true;
      this.recordFailedTarget(appTarget);
      this.keptBackups.add(this.appPrev);
      return;
    }
    if (!prevIsDir)
      return;
    let destOccupied = true;
    try {
      destOccupied = tryLstat(this.fsOps, this.appDest) !== null || tryLstat(this.fsOps, appTarget) !== null || findAppEntry(dirname5(this.appDest), MACOS_APP_NAME, this.fsOps) !== null;
    } catch {
      destOccupied = true;
    }
    if (destOccupied || !tryMoveAndConfirmGone(this.fsOps, this.appPrev, appTarget)) {
      this.rollbackFailed = true;
      this.recordFailedTarget(appTarget);
      this.keptBackups.add(this.appPrev);
    }
  }
  cleanupStagingSync() {
    for (const target of this.targets) {
      tryRemove2(this.fsOps, target.installPath, false);
      if (!this.keptBackups.has(target.prevPath))
        tryRemove2(this.fsOps, target.prevPath, false);
    }
    if (this.appStageDir !== null)
      tryRemove2(this.fsOps, this.appStageDir, true);
    if (this.appPrev !== null && !this.keptBackups.has(this.appPrev)) {
      tryRemove2(this.fsOps, this.appPrev, true);
    }
    if (this.appStagingRoot !== null) {
      tryRemoveDirIfEmpty(this.fsOps, this.appStagingRoot);
      tryRemoveDirIfEmpty(this.fsOps, dirname5(this.appStagingRoot));
    }
    if (this.tmpDir !== null)
      tryRemove2(this.fsOps, this.tmpDir, true);
  }
}

// scripts/installer/verify.ts
import { createHash as createHash5, createPublicKey, verify } from "crypto";
import { accessSync, constants as fsConstants7, readFileSync as readFileSync4, statSync as statSync2 } from "fs";
var EMBEDDED_KEY_PATTERN = /^[A-Za-z0-9_-]{43}$/;
var SPKI_PEM_PATTERN = /^-----BEGIN PUBLIC KEY-----\r?\n[A-Za-z0-9+/=\r\n]+\r?\n-----END PUBLIC KEY-----$/;
var SIGNATURE_BYTES = 64;
var MANIFEST_SCHEMA = "stitch-release/1";
var SUMS_LINE_PATTERN = /^([a-f0-9]{64})[ \t]+(\S+)$/;
function sha256Hex(data) {
  return createHash5("sha256").update(data).digest("hex");
}
function validateEmbeddedPublicKey(raw) {
  if (raw === undefined || !EMBEDDED_KEY_PATTERN.test(raw)) {
    throw new InstallerError("missing or invalid embedded release public key");
  }
  return raw;
}
function loadExternalPublicKey(pubkeyFile) {
  let isFile = false;
  try {
    isFile = statSync2(pubkeyFile).isFile();
  } catch {
    isFile = false;
  }
  if (!isFile) {
    throw new InstallerError(`public key file not found: ${pubkeyFile}`);
  }
  try {
    accessSync(pubkeyFile, fsConstants7.R_OK);
  } catch (cause) {
    throw new InstallerError(`public key file is not readable: ${pubkeyFile}`, { cause });
  }
  let pem;
  try {
    pem = readFileSync4(pubkeyFile, "utf8");
  } catch (cause) {
    throw new InstallerError(`public key file is not readable: ${pubkeyFile}`, { cause });
  }
  return parseSpkiEd25519Pem(pem);
}
function parseSpkiEd25519Pem(pem) {
  const trimmed = pem.trim();
  if (!SPKI_PEM_PATTERN.test(trimmed)) {
    throw new InstallerError("invalid release checksum signature");
  }
  let key;
  try {
    key = createPublicKey({ key: trimmed, format: "pem", type: "spki" });
  } catch (cause) {
    throw new InstallerError("invalid release checksum signature", { cause });
  }
  if (key.asymmetricKeyType !== "ed25519") {
    throw new InstallerError("invalid release checksum signature");
  }
  return key;
}
function parseEmbeddedEd25519Key(jwkX) {
  const validated = validateEmbeddedPublicKey(jwkX);
  let key;
  try {
    key = createPublicKey({
      format: "jwk",
      key: { kty: "OKP", crv: "Ed25519", x: validated }
    });
  } catch (cause) {
    throw new InstallerError("invalid release checksum signature", { cause });
  }
  if (key.asymmetricKeyType !== "ed25519") {
    throw new InstallerError("invalid release checksum signature");
  }
  return key;
}
function verifySumsSignature(sumsBytes, sigBytes, publicKey) {
  const { byteLength } = sigBytes;
  const signatures = byteLength === SIGNATURE_BYTES ? [sigBytes] : byteLength === 2 * SIGNATURE_BYTES ? [sigBytes.subarray(0, SIGNATURE_BYTES), sigBytes.subarray(SIGNATURE_BYTES)] : [];
  if (publicKey.asymmetricKeyType !== "ed25519" || !signatures.some((signature) => verify(null, sumsBytes, publicKey, signature))) {
    throw new ReleaseSetError("invalid release checksum signature");
  }
}
function parseSha256Sums(sumsBytes) {
  let text;
  try {
    text = new TextDecoder("utf-8", { fatal: true }).decode(sumsBytes);
  } catch (cause) {
    throw new ReleaseSetError("SHA256SUMS is not valid UTF-8", { cause });
  }
  const map = new Map;
  for (const line of text.split(/\r?\n/)) {
    if (line === "")
      continue;
    const match = SUMS_LINE_PATTERN.exec(line);
    if (!match) {
      throw new ReleaseSetError("SHA256SUMS contains a malformed line");
    }
    const digest = match[1];
    const filename = match[2];
    if (digest === undefined || filename === undefined) {
      throw new ReleaseSetError("SHA256SUMS contains a malformed line");
    }
    if (map.has(filename)) {
      throw new ReleaseSetError(`SHA256SUMS contains duplicate entry for ${filename}`);
    }
    map.set(filename, digest);
  }
  return map;
}
function isPlainObject(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
function verifyAndParseManifest(manifestBytes, sums, pinnedVersion) {
  const wantManifest = sums.get("manifest.json");
  if (wantManifest === undefined) {
    throw new ReleaseSetError("SHA256SUMS does not list manifest.json");
  }
  const gotManifest = sha256Hex(manifestBytes);
  if (gotManifest !== wantManifest) {
    throw new ReleaseSetError(`manifest.json checksum mismatch (expected ${wantManifest}, got ${gotManifest})`);
  }
  let text;
  try {
    text = new TextDecoder("utf-8", { fatal: true }).decode(manifestBytes);
  } catch (cause) {
    throw new ReleaseSetError("manifest.json is not valid UTF-8", { cause });
  }
  let parsed;
  try {
    parsed = JSON.parse(text);
  } catch (cause) {
    throw new ReleaseSetError("manifest.json is not valid JSON", { cause });
  }
  if (!isPlainObject(parsed) || parsed.schema !== MANIFEST_SCHEMA) {
    throw new ReleaseSetError(`manifest.json is not ${MANIFEST_SCHEMA}: an older release installs with the install.sh published beside it`);
  }
  if (parsed.tool !== "stitchwire") {
    throw new ReleaseSetError("manifest.json is not of a stitchwire release");
  }
  const { version, assets, requires } = parsed;
  if (typeof version !== "string" || !SEMVER_PATTERN.test(version)) {
    throw new ReleaseSetError("manifest.json does not declare a version of the form X.Y.Z");
  }
  if (pinnedVersion !== null && version !== pinnedVersion) {
    throw new ReleaseSetError(`the release names version ${version}, not the requested ${pinnedVersion}`);
  }
  const candidateFile = `stitchwire-${version}`;
  if (!Array.isArray(assets) || !assets.some((asset) => isPlainObject(asset) && asset.kind === "candidate" && asset.name === candidateFile)) {
    throw new ReleaseSetError(`manifest.json does not list the runtime ${candidateFile}`);
  }
  if (!Array.isArray(requires))
    throw new ReleaseSetError("manifest.json does not state what it requires");
  let minBunVersion = null;
  for (const entry of requires) {
    if (!isPlainObject(entry) || typeof entry.version !== "string" || !SEMVER_PATTERN.test(entry.version))
      throw new ReleaseSetError("manifest.json has a malformed requirement");
    if (entry.tool !== "bun")
      throw new ReleaseSetError(`manifest.json requires ${String(entry.tool)}, unknown to this installer`);
    minBunVersion = entry.version;
  }
  return { version, candidateFile, minBunVersion };
}
async function fetchAndVerifyRelease(params) {
  const { source, pinnedVersion, verificationKey, logger } = params;
  logger.say(`fetching release manifest from ${source.origin}\u2026`);
  const manifestBytes = await source.readMetadata("manifest.json");
  const sumsBytes = await source.readMetadata("SHA256SUMS");
  let sigBytes;
  try {
    sigBytes = await source.readMetadata("SHA256SUMS.sig");
  } catch (err) {
    if (err instanceof InstallerAbortError)
      throw err;
    throw new ReleaseSetError("cannot fetch release checksum signature", { cause: err });
  }
  verifySumsSignature(sumsBytes, sigBytes, verificationKey);
  const sums = parseSha256Sums(sumsBytes);
  const manifest = verifyAndParseManifest(manifestBytes, sums, pinnedVersion);
  await source.verifyListed(sums);
  return { ...manifest, sums };
}

// scripts/installer/main.ts
var EMBEDDED_PUBLIC_KEY_ENV = "STITCHWIRE_RELEASE_PUBLIC_KEY";
function defaultStreams() {
  return {
    writeStdout(text) {
      writeSync3(1, text);
    },
    writeStderr(text) {
      writeSync3(2, text);
    }
  };
}
function signalExitCodeFromReason(reason) {
  const text = reason instanceof Error ? reason.message : typeof reason === "string" ? reason : "";
  if (text === "SIGINT")
    return 130;
  if (text === "SIGTERM")
    return 143;
  return null;
}
function releaseSource(params) {
  const { cli, resolved, transport, signal } = params;
  if (cli.fromFolder !== null)
    return folderSource(cli.fromFolder, signal);
  const baseUrl = resolveReleaseBase({
    releaseBase: resolved.releaseBase,
    repo: resolved.repo,
    pinnedVersion: cli.version
  });
  return networkSource(baseUrl, {
    ...transport,
    caPem: loadCustomCa(resolved.curlCaBundle),
    signal
  });
}
async function runInstall(params) {
  const { cli, resolved, embeddedPublicKey, logger, tx, restarted, signal, deps } = params;
  const fsOps = deps?.fsOps ?? defaultFsOps;
  const runner = deps?.runner ?? runProcess;
  const which = deps?.which ?? ((cmd) => Bun.which(cmd));
  const bunExecPath = deps?.bunExecPath ?? process.execPath;
  const source = releaseSource({ cli, resolved, transport: deps?.transport, signal });
  const verificationKey = cli.pubkeyFile !== null ? loadExternalPublicKey(cli.pubkeyFile) : parseEmbeddedEd25519Key(embeddedPublicKey);
  if (cli.withMacosApp)
    checkMacosAppTools(which);
  const binDest = join7(resolved.binDir, "stitchwire");
  const previousVersion = await probeExistingVersion({
    binDest,
    bunExecPath,
    lstat: fsOps.lstatSync,
    access: fsOps.accessSync,
    runner,
    signal
  });
  tx.tmpDir = fsOps.mkdtempSync(join7(deps?.tempBaseDir ?? tmpdir(), "stitchwire-install-"));
  const { version, candidateFile, minBunVersion, sums } = await fetchAndVerifyRelease({
    source,
    pinnedVersion: cli.version,
    verificationKey,
    logger
  });
  if (previousVersion !== null && (compareVersions(version, previousVersion) ?? 0) < 0) {
    throw new RefusalError(`${previousVersion} is installed and is newer than ${version}; not downgrading`);
  }
  if (minBunVersion !== null && Bun.semver.order(Bun.version, minBunVersion) < 0) {
    throw new RefusalError(`stitchwire ${version} needs Bun ${minBunVersion} or newer, and this is Bun ${Bun.version} (${bunExecPath})`);
  }
  const rawTargets = [
    {
      remote: candidateFile,
      staged: join7(tx.tmpDir, "install", "bin", "stitchwire"),
      dest: binDest,
      mode: 493,
      executable: true
    }
  ];
  if (resolved.platform === "darwin") {
    rawTargets.push({
      remote: `${candidateFile}.darwin-${resolved.arch}.node`,
      staged: join7(tx.tmpDir, "install", "native", `darwin-${resolved.arch}.node`),
      dest: join7(resolved.nativeDir, `darwin-${resolved.arch}.node`),
      mode: 420,
      executable: false
    });
  }
  const destPaths = rawTargets.map((item) => item.dest);
  tx.targets = destPaths.map((dest) => ({
    dest,
    installPath: `${dest}.install.${tx.suffix}`,
    prevPath: `${dest}.prev.${tx.suffix}`
  }));
  checkDestSlots(destPaths, fsOps);
  if (cli.withMacosApp)
    checkAppSlot(resolved.appDir, fsOps);
  const targets = [];
  const pendingIndices = [];
  for (let i = 0;i < rawTargets.length; i += 1) {
    const spec = rawTargets[i];
    if (spec === undefined)
      continue;
    const wantSha = sums.get(spec.remote);
    if (wantSha === undefined)
      throw new ReleaseSetError(`SHA256SUMS does not list ${spec.remote}`);
    const target = { ...spec, wantSha };
    targets.push(target);
    fsOps.mkdirSync(dirname6(target.staged), { recursive: true, mode: 448 });
    const existing = inspectRegularFile(target.dest, fsOps);
    if (existing !== null && existing.mode === target.mode && existing.sha256 === wantSha) {
      logger.say(`${target.dest}: already ${version} (unchanged)`);
      writeExclusiveCopy(target.dest, target.staged, 384, fsOps);
      continue;
    }
    logger.say(`downloading ${target.remote}\u2026`);
    const downloaded = await source.saveArtifact(target.remote, target.staged);
    if (downloaded.sha256 !== wantSha) {
      throw new ReleaseSetError(`${target.remote} checksum mismatch (expected ${wantSha}, got ${downloaded.sha256}); existing installation untouched`);
    }
    pendingIndices.push(i);
  }
  let stagedAppState = null;
  if (cli.withMacosApp) {
    stagedAppState = await stageMacosApp({
      version,
      arch: resolved.arch,
      source,
      sums,
      tmpDir: tx.tmpDir,
      appDir: resolved.appDir,
      logger,
      runner,
      fsOps,
      signal
    });
    tx.appDest = stagedAppState.appDest;
    tx.appOrigPath = stagedAppState.appOrigPath;
  }
  const binTarget = targets[0];
  if (binTarget === undefined)
    throw new InstallerError("missing runtime installation target");
  await verifyStagedBinaryVersion({
    stagedBinPath: binTarget.staged,
    expectedVersion: version,
    bunExecPath,
    runner,
    signal
  });
  const appPending = stagedAppState?.pending === true;
  const changed = pendingIndices.length > 0 || appPending;
  const configured = resolved.configDir.length > 0 && (tryStat(fsOps, join7(resolved.configDir, "node.json"))?.isFile() === true || tryStat(fsOps, join7(resolved.configDir, "broker.json"))?.isFile() === true);
  const askBrief = (binary) => readBrief({
    binary,
    bunExecPath,
    env: {
      ...processEnv,
      STITCHWIRE_CONFIG_DIR: resolved.configDir,
      ...resolved.home === "" ? {} : { HOME: resolved.home }
    },
    runner,
    signal
  });
  let before = null;
  let services = [];
  if (changed && previousVersion !== version) {
    if (configured) {
      before = await askBrief(binTarget.staged);
      refuseAboveCeiling(before, version);
    }
    services = await findServices({
      platform: resolved.platform,
      runtime: binDest,
      runner,
      signal
    });
  }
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
      async confirm() {
        for (const service of services) {
          logger.say(`restarting ${service.name}\u2026`);
          restarted.push(service);
          await restartService(service, runner, signal);
        }
        if (services.length > 0 && before !== null)
          await confirmServices({
            services,
            before,
            version,
            read: () => askBrief(binDest),
            logger,
            signal,
            deadlineMs: deps?.confirmDeadlineMs
          });
      },
      signal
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
        existingAppName: null,
        runner,
        fsOps,
        signal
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
  const warnings = [];
  if (!isDirInPath(resolved.pathEnv, resolved.binDir))
    warnings.push(`add ${resolved.binDir} to your PATH to invoke \`stitchwire\` directly`);
  for (const { role, running } of before?.daemons ?? [])
    if (running && !services.some((service) => service.role === role))
      warnings.push(`the running ${role} is no service this installer can restart: restart it to run ${version}`);
  for (const { name, role } of services)
    if (!before?.daemons.some((daemon) => daemon.role === role))
      warnings.push(`${name} restarted, but its configuration is not in ${resolved.configDir}: version not confirmed`);
  for (const warning of warnings)
    logger.say(`note: ${warning}`);
  if (cli.jsonMode) {
    logger.stdoutLine(JSON.stringify(buildJsonSummary({
      previousVersion,
      version,
      changed,
      binPath: binDest,
      configured,
      restarted: restarted.map((service) => service.name),
      warnings
    })));
  }
}
async function runInstallerMain(argv, env, options = {}) {
  const streams = options.streams ?? defaultStreams();
  const fsOps = options.deps?.fsOps ?? defaultFsOps;
  const rawEmbeddedKey = env[EMBEDDED_PUBLIC_KEY_ENV];
  delete env[EMBEDDED_PUBLIC_KEY_ENV];
  let interruptedExitCode = null;
  const shutdownController = new AbortController;
  const onExternalAbort = () => {
    const mapped = signalExitCodeFromReason(options.signal?.reason);
    if (mapped !== null && interruptedExitCode === null)
      interruptedExitCode = mapped;
    shutdownController.abort(options.signal?.reason);
  };
  if (options.signal !== undefined) {
    if (options.signal.aborted)
      onExternalAbort();
    else
      options.signal.addEventListener("abort", onExternalAbort, { once: true });
  }
  const onSigint = () => {
    if (interruptedExitCode === null)
      interruptedExitCode = 130;
    shutdownController.abort(new Error("SIGINT"));
  };
  const onSigterm = () => {
    if (interruptedExitCode === null)
      interruptedExitCode = 143;
    shutdownController.abort(new Error("SIGTERM"));
  };
  const attachSignals = options.attachProcessSignals ?? true;
  if (attachSignals) {
    process.on("SIGINT", onSigint);
    process.on("SIGTERM", onSigterm);
  }
  const tx = new InstallTransaction(fsOps);
  const tempBaseDir = options.deps?.tempBaseDir ?? (env.TMPDIR && env.TMPDIR.length > 0 ? env.TMPDIR : undefined);
  let resolved = null;
  let releaseLock = null;
  const restarted = [];
  try {
    const embeddedPublicKey = validateEmbeddedPublicKey(rawEmbeddedKey);
    const cli = parseCliArgs(argv);
    if (cli.help) {
      streams.writeStdout(USAGE_TEXT);
      return 0;
    }
    resolved = resolveEnvironment(env, options.platform ?? process.platform, options.arch ?? process.arch, cli.withMacosApp);
    releaseLock = acquireInstallLock(resolved.prefix, tx.suffix);
    await runInstall({
      cli,
      resolved,
      embeddedPublicKey,
      logger: createLogger(cli.jsonMode, streams),
      tx,
      restarted,
      signal: shutdownController.signal,
      deps: { ...options.deps, tempBaseDir }
    });
    return 0;
  } catch (err) {
    const isSignalAbort = interruptedExitCode !== null || err instanceof InstallerAbortError || shutdownController.signal.aborted;
    const runner = options.deps?.runner ?? runProcess;
    const stagedCopy = tx.appStageDir !== null ? join7(tx.appStageDir, MACOS_APP_NAME) : null;
    if (resolved !== null && !resolved.skipLaunchServices && stagedCopy !== null && tryLstat(fsOps, stagedCopy) !== null) {
      await unregisterLaunchServicesPath({
        appPath: stagedCopy,
        runner,
        fsOps,
        bestEffort: true
      });
    }
    tx.rollbackAndCleanupSync((line) => streams.writeStderr(`${line}
`));
    if (resolved !== null && !resolved.skipLaunchServices && tx.appUnregisteredPath !== null && !tx.rollbackFailed && tryLstat(fsOps, tx.appUnregisteredPath)?.isDirectory() === true) {
      await registerLaunchServicesPath({
        appPath: tx.appUnregisteredPath,
        runner,
        fsOps,
        bestEffort: true
      });
    }
    if (!tx.rollbackFailed) {
      for (const service of restarted) {
        try {
          await restartService(service, runner);
          streams.writeStderr(`stitchwire-install: ${service.name}: restarted on the previous version
`);
        } catch (cause) {
          const detail = cause instanceof Error ? cause.message : String(cause);
          streams.writeStderr(`stitchwire-install: error: ${detail}; it runs the previous files once restarted
`);
        }
      }
    }
    if (!isSignalAbort) {
      const message = err instanceof Error ? err.message : String(err);
      streams.writeStderr(`${message}
`);
    }
    if (interruptedExitCode !== null)
      return interruptedExitCode;
    if (err instanceof InstallerError)
      return err.exitCode;
    return 1;
  } finally {
    tx.rollbackAndCleanupSync((line) => streams.writeStderr(`${line}
`));
    releaseLock?.();
    if (options.signal !== undefined)
      options.signal.removeEventListener("abort", onExternalAbort);
    if (attachSignals) {
      process.off("SIGINT", onSigint);
      process.off("SIGTERM", onSigterm);
    }
  }
}

// scripts/installer/entry.ts
var exitCode = await runInstallerMain(process.argv.slice(2), processEnv);
process.exit(exitCode);
__STITCHWIRE_INSTALLER_EOF__
}

main "$@"
