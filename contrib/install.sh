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
# The candidate file name is not taken from the manifest: it is stitchwire-<version>, and the manifest
# must say exactly that. This installer is for a single machine; it is not how a fleet rolls back.
#
# Requires bash and Bun (https://bun.sh); this script never installs Bun.
# `--with-macos-app` on macOS additionally requires tar, codesign, plutil and ditto.
#
# Options:
#   --json                   Emit machine-readable JSON on stdout (progress messages go to stderr)
#   --pubkey <file>          Verify SHA256SUMS.sig with an Ed25519 SPKI PEM public key file
#   --with-macos-app         On macOS, install the signed StitchWire.app archive to $STITCHWIRE_APP_DIR
#   -h, --help               Print this usage summary
#
# Environment overrides:
#   STITCHWIRE_REPO          GitHub owner/repo (default: max-listov/stitchwire)
#   STITCHWIRE_VERSION       Pin a specific version, e.g. 0.58.1 or v0.58.1 (default: latest)
#   STITCHWIRE_RELEASE_BASE  Override release asset base URL (for mirrors or isolated tests)
#   STITCHWIRE_PREFIX        Installation prefix (default: $HOME/.local)
#   STITCHWIRE_APP_DIR       macOS .app install directory for --with-macos-app (default: $HOME/Applications)
#   STITCHWIRE_SKIP_LAUNCHSERVICES  Set to 1 to skip macOS LaunchServices registration after --with-macos-app (0|1, default: 0)
#   STITCHWIRE_CONFIG_DIR    Config directory checked for `configured` in --json (default: $HOME/.config/stitchwire)
#   STITCHWIRE_BUN           Explicit path to bun executable (default: `bun` on PATH, then ~/.bun/bin/bun)
set -euo pipefail
RELEASE_PUBLIC_KEY='0MFAOg326fFnUfZakiWAzOjZaTZn4iqby-r2mntzB2c'

die() { printf 'stitchwire-install: error: %s\n' "$1" >&2; exit 1; }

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
// scripts/installer/main.ts
import { writeSync as writeSync3 } from "fs";
import { tmpdir } from "os";
import { dirname as dirname5, join as join5 } from "path";

// scripts/installer/cli.ts
import { join } from "path";
var DEFAULT_REPO = "max-listov/stitchwire";
var REPO_PATTERN = /^[A-Za-z0-9._-]+\/[A-Za-z0-9._-]+$/;
var VERSION_PIN_PATTERN = /^v?[0-9]+\.[0-9]+\.[0-9]+$/;
var USAGE_TEXT = `Usage: install.sh [--json] [--pubkey <spki-pem-file>] [--with-macos-app] [--help]

Options:
  --json            Emit one JSON summary line on stdout (progress goes to stderr)
  --pubkey <file>   Verify SHA256SUMS.sig with an external Ed25519 SPKI PEM public key file
  --with-macos-app  On macOS, install signed StitchWire.app into $STITCHWIRE_APP_DIR
  -h, --help        Show this help text
`;

class InstallerError extends Error {
  exitCode;
  constructor(message, options) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.name = "InstallerError";
    this.exitCode = options?.exitCode ?? 1;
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
function parseCliArgs(argv) {
  let jsonMode = false;
  let pubkeyFile = null;
  let withMacosApp = false;
  let help = false;
  for (let i = 0;i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === undefined)
      continue;
    if (arg === "--json") {
      jsonMode = true;
    } else if (arg === "--pubkey") {
      const next = argv[i + 1];
      if (next === undefined) {
        throw new InstallerError("--pubkey requires a path to an Ed25519 SPKI PEM public key file");
      }
      if (next.length === 0) {
        throw new InstallerError("--pubkey requires a non-empty file path");
      }
      pubkeyFile = next;
      i += 1;
    } else if (arg.startsWith("--pubkey=")) {
      const value = arg.slice("--pubkey=".length);
      if (value.length === 0) {
        throw new InstallerError("--pubkey requires a non-empty file path");
      }
      pubkeyFile = value;
    } else if (arg === "--with-macos-app") {
      withMacosApp = true;
    } else if (arg === "-h" || arg === "--help") {
      help = true;
    } else {
      throw new InstallerError(`unknown option: ${arg}`);
    }
  }
  return { jsonMode, pubkeyFile, withMacosApp, help };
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
function validatePinnedVersion(raw) {
  if (!VERSION_PIN_PATTERN.test(raw)) {
    throw new InstallerError(`STITCHWIRE_VERSION must be of the form X.Y.Z or vX.Y.Z (got '${raw}')`);
  }
  return raw;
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
    throw new InstallerError(`unsupported OS '${platformRaw}' (StitchWire runtime supports Linux and macOS only)`);
  }
  let arch;
  if (archRaw === "arm64") {
    arch = "arm64";
  } else if (archRaw === "x64") {
    arch = "x64";
  } else {
    throw new InstallerError(`unsupported architecture '${archRaw}' (supported: arm64, x64)`);
  }
  if (withMacosApp && platform !== "darwin") {
    throw new InstallerError("--with-macos-app is supported on macOS (darwin) only");
  }
  const repoRaw = env.STITCHWIRE_REPO && env.STITCHWIRE_REPO.length > 0 ? env.STITCHWIRE_REPO : DEFAULT_REPO;
  const repo = validateRepo(repoRaw);
  const pinnedRaw = env.STITCHWIRE_VERSION && env.STITCHWIRE_VERSION.length > 0 ? env.STITCHWIRE_VERSION : null;
  const pinnedVersion = pinnedRaw === null ? null : validatePinnedVersion(pinnedRaw);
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
    pinnedVersion,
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
  return {
    tool: "stitchwire",
    previousVersion: params.previousVersion && params.previousVersion.length > 0 ? params.previousVersion : null,
    installedVersion: params.installedVersion,
    changed: params.changed,
    path: params.binPath,
    configured: params.configured,
    warnings: params.pathWarning ? [params.pathWarning] : []
  };
}

// scripts/installer/install.ts
import { createHash as createHash2 } from "crypto";
import * as nodeFs from "fs";

// scripts/installer/macos-app.ts
import {
  constants as fsConstants4
} from "fs";
import { dirname as dirname2, join as join3 } from "path";

// scripts/installer/macos-launchservices.ts
import { constants as fsConstants2 } from "fs";
import { dirname, join as join2, resolve } from "path";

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
    env: options.env ?? process.env,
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

// scripts/installer/macos-launchservices.ts
var MACOS_APP_BUNDLE_ID = "com.stitchwire.app";
var LSREGISTER_PATH = "/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister";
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
  if (fsOps.realpathSync === undefined)
    return appPath;
  if (fsOps.lstatSync !== undefined && tryLstat(fsOps, appPath) === null) {
    return appPath;
  }
  try {
    return fsOps.realpathSync(appPath);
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

// scripts/installer/transport.ts
import { createHash, X509Certificate } from "crypto";
import {
  closeSync,
  constants as fsConstants3,
  fsyncSync,
  openSync,
  readFileSync,
  statSync,
  unlinkSync,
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
    const version = params.pinnedVersion.replace(/^v/, "");
    return `https://github.com/${params.repo}/releases/download/v${version}`;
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
    throw new InstallerError(`cannot read CURL_CA_BUNDLE (${curlCaBundlePath})`, { cause });
  }
  if (!isRegularFile) {
    throw new InstallerError(`CURL_CA_BUNDLE (${curlCaBundlePath}) is not a regular file`);
  }
  let pem;
  try {
    pem = readFileSync(curlCaBundlePath, "utf8");
  } catch (cause) {
    throw new InstallerError(`cannot read CURL_CA_BUNDLE (${curlCaBundlePath})`, { cause });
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
function classifyFetchFailure(initialUrl, err, shutdownSignal) {
  if (shutdownSignal?.aborted) {
    return new InstallerAbortError("download interrupted", { cause: shutdownSignal.reason });
  }
  if (err instanceof InstallerError || err instanceof InstallerAbortError)
    return err;
  const detail = err instanceof Error ? err.message : String(err);
  return new InstallerError(`cannot fetch ${initialUrl}: ${detail}`, { cause: err });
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
    throw new InstallerError(`cannot fetch ${initialUrl}: invalid URL`, { cause });
  }
  for (let redirects = 0;; redirects += 1) {
    if (options.signal?.aborted) {
      throw new InstallerAbortError("download interrupted", { cause: options.signal.reason });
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
        throw new InstallerError(`cannot fetch ${initialUrl}: too many redirects (limit ${MAX_REDIRECTS})`);
      }
      const location = response.headers.get("location");
      if (!location) {
        throw new InstallerError(`cannot fetch ${initialUrl}: redirect ${response.status} missing Location header`);
      }
      let nextUrl;
      try {
        nextUrl = new URL(location, currentUrl);
      } catch (cause) {
        throw new InstallerError(`cannot fetch ${initialUrl}: invalid redirect Location '${location}'`, {
          cause
        });
      }
      if (nextUrl.username !== "" || nextUrl.password !== "") {
        throw new InstallerError(`cannot fetch ${initialUrl}: redirect target must not carry credentials`);
      }
      if (nextUrl.protocol !== "https:") {
        const proto = nextUrl.protocol.replace(/:$/, "");
        throw new InstallerError(`cannot fetch ${initialUrl}: redirect to protocol "${proto}" is not supported (redirects must use https)`);
      }
      currentUrl = nextUrl;
      continue;
    }
    if (!response.ok) {
      await cancelBodySafely(response.body);
      throw new InstallerError(`cannot fetch ${initialUrl}: HTTP ${response.status}`);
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
    throw new InstallerError(`cannot fetch ${initialUrl}: response exceeds maximum size of ${maxBytes} bytes`);
  }
}
function throwIfSignalAborted(initialUrl, combinedSignal, shutdownSignal) {
  if (shutdownSignal?.aborted) {
    throw new InstallerAbortError("download interrupted", { cause: shutdownSignal.reason });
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
        throw new InstallerError(`cannot fetch ${url}: response exceeds maximum size of ${maxBytes} bytes`);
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
    fd = openSync(destPath, fsConstants3.O_WRONLY | fsConstants3.O_CREAT | fsConstants3.O_EXCL | fsConstants3.O_NOFOLLOW, 384);
  } catch (err) {
    await cancelBodySafely(response.body);
    throw classifyFetchFailure(url, err, options.signal);
  }
  const hash = createHash("sha256");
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
            throw new InstallerError(`cannot fetch ${url}: response exceeds maximum size of ${maxBytes} bytes`);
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
      unlinkSync(destPath);
    } catch {}
    throw classifyFetchFailure(url, err, options.signal);
  }
}

// scripts/installer/macos-app.ts
var MACOS_APP_NAME = "StitchWire.app";
var REQUIRED_MACOS_TOOLS = ["tar", "codesign", "plutil", "ditto"];
function errnoCode(err) {
  if (typeof err === "object" && err !== null && "code" in err) {
    const code = err.code;
    return typeof code === "string" ? code : undefined;
  }
  return;
}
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
  const { version, arch, baseUrl, sums, tmpDir, appDir, logger, runner, fsOps, transport } = params;
  const archiveName = `stitchwire-app-${version}.darwin-${arch}.tar.gz`;
  const wantApp = sums.get(archiveName);
  if (wantApp === undefined) {
    throw new InstallerError(`SHA256SUMS does not list ${archiveName}`);
  }
  const appTar = join3(tmpDir, archiveName);
  logger.say(`downloading ${archiveName}\u2026`);
  const downloaded = await fetchToFile(`${baseUrl}/${archiveName}`, appTar, transport);
  if (downloaded.sha256 !== wantApp) {
    throw new InstallerError(`${archiveName} checksum mismatch (expected ${wantApp}, got ${downloaded.sha256}); existing installation untouched`);
  }
  const appExtract = join3(tmpDir, "app-extract.noindex");
  fsOps.mkdirSync(appExtract, { recursive: true, mode: 448 });
  const extracted = await runner(["tar", "-xzf", appTar, "-C", appExtract], {
    timeoutMs: TAR_EXTRACT_TIMEOUT_MS,
    signal: transport.signal
  });
  if (extracted.aborted || transport.signal?.aborted) {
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
    fsOps.accessSync(launcherPath, fsConstants4.R_OK | fsConstants4.X_OK);
  } catch (cause) {
    throw new InstallerError("extracted StitchWire.app lacks executable stitchwire-launcher", {
      cause
    });
  }
  const stagedSigned = await verifyCodesign(stagedApp, runner, transport.signal);
  if (!stagedSigned) {
    throw new InstallerError("extracted StitchWire.app failed codesign verification");
  }
  const appDest = join3(appDir, MACOS_APP_NAME);
  const existingAppName = findAppEntry(appDir, MACOS_APP_NAME, fsOps);
  const appOrigPath = existingAppName === null ? null : join3(appDir, existingAppName);
  const wantFp = await bundleFingerprint(stagedApp, runner, fsOps, transport.signal);
  const gotFp = existingAppName === MACOS_APP_NAME ? await bundleFingerprint(appDest, runner, fsOps, transport.signal) : null;
  if (existingAppName === MACOS_APP_NAME && wantFp !== null && gotFp === wantFp && await verifyCodesign(appDest, runner, transport.signal)) {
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
var fsConstants5 = nodeFs.constants;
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
  const hash = createHash2("sha256");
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
    outFd = fsOps.openSync(dstPath, fsConstants5.O_WRONLY | fsConstants5.O_CREAT | fsConstants5.O_EXCL | fsConstants5.O_NOFOLLOW, 384);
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
  const inFd = fsOps.openSync(srcPath, fsConstants5.O_RDONLY | fsConstants5.O_NOFOLLOW);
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
    inFd = fsOps.openSync(dest, fsConstants5.O_RDONLY | fsConstants5.O_NOFOLLOW);
  } catch (err) {
    const code = errnoCode(err);
    if (code === "ENOENT")
      return false;
    if (code === "EACCES") {
      try {
        fsOps.linkSync(dest, prevPath);
        return true;
      } catch (linkErr) {
        throw new InstallerError(`cannot back up unreadable destination ${dest}`, { cause: linkErr });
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
    fd = fsOps.openSync(path, fsConstants5.O_RDONLY | fsConstants5.O_NOFOLLOW);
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
      fsOps.accessSync(target.dest, target.executable ? fsConstants5.R_OK | fsConstants5.X_OK : fsConstants5.R_OK);
    } catch (cause) {
      throw new InstallerError(target.executable ? `installed runtime ${target.dest} is not readable and executable` : `installed file ${target.dest} is not readable`, { cause });
    }
    let fd;
    try {
      fd = fsOps.openSync(target.dest, fsConstants5.O_RDONLY | fsConstants5.O_NOFOLLOW);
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

// scripts/installer/phase2.ts
import { dirname as dirname3, join as join4 } from "path";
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
    fsOps.mkdirSync(dirname3(target.dest), { recursive: true });
    writeExclusiveCopy(target.staged, paths.installPath, target.mode, fsOps);
    backupExistingDestination(target.dest, paths.prevPath, fsOps);
  }
  if (appPending && stagedAppState !== null) {
    const appStagingRoot = resolveInstallerAppStagingRoot(appDir, fsOps, { home, ...appStaging });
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
      tx.appPrev = join4(appStagingRoot, `${MACOS_APP_NAME}.prev.${tx.suffix}.noindex`);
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
    fsOps.renameSync(join4(tx.appStageDir, MACOS_APP_NAME), stagedAppState.appDest);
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

// scripts/installer/transaction.ts
import { randomBytes } from "crypto";
import { dirname as dirname4 } from "path";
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
      writeErr("stitchwire-install: error: interrupted while replacing files; the previous installation was put back");
      return;
    }
    writeErr("stitchwire-install: error: interrupted while replacing files; rollback did not complete and the installation may be incomplete");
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
      destOccupied = tryLstat(this.fsOps, this.appDest) !== null || tryLstat(this.fsOps, appTarget) !== null || findAppEntry(dirname4(this.appDest), MACOS_APP_NAME, this.fsOps) !== null;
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
      tryRemoveDirIfEmpty(this.fsOps, dirname4(this.appStagingRoot));
    }
    if (this.tmpDir !== null)
      tryRemove2(this.fsOps, this.tmpDir, true);
  }
}

// scripts/installer/verify.ts
import { createHash as createHash3, createPublicKey, verify } from "crypto";
import { accessSync as accessSync2, constants as fsConstants6, readFileSync as readFileSync2, statSync as statSync3 } from "fs";
var EMBEDDED_KEY_PATTERN = /^[A-Za-z0-9_-]{43}$/;
var SPKI_PEM_PATTERN = /^-----BEGIN PUBLIC KEY-----\r?\n[A-Za-z0-9+/=\r\n]+\r?\n-----END PUBLIC KEY-----$/;
var SUMS_LINE_PATTERN = /^([a-f0-9]{64})[ \t]+(\S+)$/;
var SEMVER_PATTERN = /^[0-9]+\.[0-9]+\.[0-9]+$/;
function sha256Hex(data) {
  return createHash3("sha256").update(data).digest("hex");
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
    isFile = statSync3(pubkeyFile).isFile();
  } catch {
    isFile = false;
  }
  if (!isFile) {
    throw new InstallerError(`public key file not found: ${pubkeyFile}`);
  }
  try {
    accessSync2(pubkeyFile, fsConstants6.R_OK);
  } catch (cause) {
    throw new InstallerError(`public key file is not readable: ${pubkeyFile}`, { cause });
  }
  let pem;
  try {
    pem = readFileSync2(pubkeyFile, "utf8");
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
  if (publicKey.asymmetricKeyType !== "ed25519" || sigBytes.byteLength !== 64 || !verify(null, sumsBytes, publicKey, sigBytes)) {
    throw new InstallerError("invalid release checksum signature");
  }
}
function parseSha256Sums(sumsBytes) {
  let text;
  try {
    text = new TextDecoder("utf-8", { fatal: true }).decode(sumsBytes);
  } catch (cause) {
    throw new InstallerError("SHA256SUMS is not valid UTF-8", { cause });
  }
  const map = new Map;
  for (const line of text.split(/\r?\n/)) {
    if (line === "")
      continue;
    const match = SUMS_LINE_PATTERN.exec(line);
    if (!match) {
      throw new InstallerError("SHA256SUMS contains a malformed line");
    }
    const digest = match[1];
    const filename = match[2];
    if (digest === undefined || filename === undefined) {
      throw new InstallerError("SHA256SUMS contains a malformed line");
    }
    if (map.has(filename)) {
      throw new InstallerError(`SHA256SUMS contains duplicate entry for ${filename}`);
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
    throw new InstallerError("SHA256SUMS does not list manifest.json");
  }
  const gotManifest = sha256Hex(manifestBytes);
  if (gotManifest !== wantManifest) {
    throw new InstallerError(`manifest.json checksum mismatch (expected ${wantManifest}, got ${gotManifest})`);
  }
  let text;
  try {
    text = new TextDecoder("utf-8", { fatal: true }).decode(manifestBytes);
  } catch (cause) {
    throw new InstallerError("manifest.json is not valid UTF-8", { cause });
  }
  let parsed;
  try {
    parsed = JSON.parse(text);
  } catch (cause) {
    throw new InstallerError("manifest.json is not valid JSON", { cause });
  }
  if (!isPlainObject(parsed) || !isPlainObject(parsed.candidate)) {
    throw new InstallerError("manifest.json does not declare a candidate.version of the form X.Y.Z");
  }
  const version = parsed.candidate.version;
  if (typeof version !== "string" || !SEMVER_PATTERN.test(version)) {
    throw new InstallerError("manifest.json does not declare a candidate.version of the form X.Y.Z");
  }
  if (pinnedVersion !== null) {
    const requested = pinnedVersion.replace(/^v/, "");
    if (version !== requested) {
      throw new InstallerError(`the release names version ${version}, not the requested ${requested}`);
    }
  }
  const candidateFile = `stitchwire-${version}`;
  if (parsed.candidate.file !== candidateFile) {
    throw new InstallerError(`manifest.json candidate.file is not ${candidateFile}`);
  }
  return { version, candidateFile };
}
async function fetchAndVerifyRelease(params) {
  const { baseUrl, pinnedVersion, verificationKey, transport, logger } = params;
  logger.say(`fetching release manifest from ${baseUrl}\u2026`);
  const manifestBytes = await fetchBytes(`${baseUrl}/manifest.json`, transport);
  const sumsBytes = await fetchBytes(`${baseUrl}/SHA256SUMS`, transport);
  let sigBytes;
  try {
    sigBytes = await fetchBytes(`${baseUrl}/SHA256SUMS.sig`, transport);
  } catch (err) {
    if (err instanceof InstallerAbortError || transport.signal?.aborted)
      throw err;
    throw new InstallerError("cannot fetch release checksum signature", { cause: err });
  }
  verifySumsSignature(sumsBytes, sigBytes, verificationKey);
  const sums = parseSha256Sums(sumsBytes);
  const { version, candidateFile } = verifyAndParseManifest(manifestBytes, sums, pinnedVersion);
  return { version, candidateFile, sums };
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
async function runInstall(params) {
  const { cli, resolved, embeddedPublicKey, logger, tx, signal, deps } = params;
  const fsOps = deps?.fsOps ?? defaultFsOps;
  const runner = deps?.runner ?? runProcess;
  const which = deps?.which ?? ((cmd) => Bun.which(cmd));
  const bunExecPath = deps?.bunExecPath ?? process.execPath;
  const baseUrl = resolveReleaseBase({
    releaseBase: resolved.releaseBase,
    repo: resolved.repo,
    pinnedVersion: resolved.pinnedVersion
  });
  const caPem = loadCustomCa(resolved.curlCaBundle);
  const transport = { ...deps?.transport, caPem, signal };
  const verificationKey = cli.pubkeyFile !== null ? loadExternalPublicKey(cli.pubkeyFile) : parseEmbeddedEd25519Key(embeddedPublicKey);
  if (cli.withMacosApp)
    checkMacosAppTools(which);
  const binDest = join5(resolved.binDir, "stitchwire");
  const previousVersion = await probeExistingVersion({
    binDest,
    bunExecPath,
    lstat: fsOps.lstatSync,
    access: fsOps.accessSync,
    runner,
    signal
  });
  tx.tmpDir = fsOps.mkdtempSync(join5(deps?.tempBaseDir ?? tmpdir(), "stitchwire-install-"));
  const { version, candidateFile, sums } = await fetchAndVerifyRelease({
    baseUrl,
    pinnedVersion: resolved.pinnedVersion,
    verificationKey,
    transport,
    logger
  });
  const rawTargets = [
    {
      remote: candidateFile,
      staged: join5(tx.tmpDir, "install", "bin", "stitchwire"),
      dest: binDest,
      mode: 493,
      executable: true
    }
  ];
  if (resolved.platform === "darwin") {
    rawTargets.push({
      remote: `${candidateFile}.darwin-${resolved.arch}.node`,
      staged: join5(tx.tmpDir, "install", "native", `darwin-${resolved.arch}.node`),
      dest: join5(resolved.nativeDir, `darwin-${resolved.arch}.node`),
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
      throw new InstallerError(`SHA256SUMS does not list ${spec.remote}`);
    const target = { ...spec, wantSha };
    targets.push(target);
    fsOps.mkdirSync(dirname5(target.staged), { recursive: true, mode: 448 });
    const existing = inspectRegularFile(target.dest, fsOps);
    if (existing !== null && existing.mode === target.mode && existing.sha256 === wantSha) {
      logger.say(`${target.dest}: already ${version} (unchanged)`);
      writeExclusiveCopy(target.dest, target.staged, 384, fsOps);
      continue;
    }
    logger.say(`downloading ${target.remote}\u2026`);
    const downloaded = await fetchToFile(`${baseUrl}/${target.remote}`, target.staged, transport);
    if (downloaded.sha256 !== wantSha) {
      throw new InstallerError(`${target.remote} checksum mismatch (expected ${wantSha}, got ${downloaded.sha256}); existing installation untouched`);
    }
    pendingIndices.push(i);
  }
  let stagedAppState = null;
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
      transport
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
  let pathWarning = null;
  if (!isDirInPath(resolved.pathEnv, resolved.binDir)) {
    pathWarning = `add ${resolved.binDir} to your PATH to invoke \`stitchwire\` directly`;
    logger.say(`note: ${pathWarning}`);
  }
  if (cli.jsonMode) {
    const configured = resolved.configDir.length > 0 && (tryStat(fsOps, join5(resolved.configDir, "node.json"))?.isFile() === true || tryStat(fsOps, join5(resolved.configDir, "broker.json"))?.isFile() === true);
    logger.stdoutLine(JSON.stringify(buildJsonSummary({
      previousVersion,
      installedVersion: version,
      changed,
      binPath: binDest,
      configured,
      pathWarning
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
  try {
    const embeddedPublicKey = validateEmbeddedPublicKey(rawEmbeddedKey);
    const cli = parseCliArgs(argv);
    if (cli.help) {
      streams.writeStdout(USAGE_TEXT);
      return 0;
    }
    resolved = resolveEnvironment(env, options.platform ?? process.platform, options.arch ?? process.arch, cli.withMacosApp);
    await runInstall({
      cli,
      resolved,
      embeddedPublicKey,
      logger: createLogger(cli.jsonMode, streams),
      tx,
      signal: shutdownController.signal,
      deps: { ...options.deps, tempBaseDir }
    });
    return 0;
  } catch (err) {
    const isSignalAbort = interruptedExitCode !== null || err instanceof InstallerAbortError || shutdownController.signal.aborted;
    if (!isSignalAbort) {
      const message = err instanceof InstallerError ? err.message : err instanceof Error ? err.message : String(err);
      streams.writeStderr(`stitchwire-install: error: ${message}
`);
    }
    const runner = options.deps?.runner ?? runProcess;
    const stagedCopy = tx.appStageDir !== null ? join5(tx.appStageDir, MACOS_APP_NAME) : null;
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
    if (interruptedExitCode !== null)
      return interruptedExitCode;
    if (err instanceof InstallerError)
      return err.exitCode;
    return 1;
  } finally {
    tx.rollbackAndCleanupSync((line) => streams.writeStderr(`${line}
`));
    if (options.signal !== undefined)
      options.signal.removeEventListener("abort", onExternalAbort);
    if (attachSignals) {
      process.off("SIGINT", onSigint);
      process.off("SIGTERM", onSigterm);
    }
  }
}

// scripts/installer/entry.ts
var exitCode = await runInstallerMain(process.argv.slice(2), process.env);
process.exit(exitCode);
__STITCHWIRE_INSTALLER_EOF__
}

main "$@"
