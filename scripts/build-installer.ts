#!/usr/bin/env bun

/**
 * Builds the standalone Bash + Bun installer (`contrib/install.sh`) from `scripts/installer/`.
 *
 * The generated file embeds the bundled TypeScript installer inside a minimal Bash 3.2 shim wrapped
 * in `main() { ... }; main "$@"` so a truncated `curl | bash` stream executes nothing. The Ed25519
 * release public key appears exactly once at column 0 in the Bash header and is forwarded through
 * `STITCHWIRE_RELEASE_PUBLIC_KEY`, then scrubbed by the JS entry before any subprocess runs.
 */

import { createPublicKey } from 'node:crypto';
import { lstatSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { chmod } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import type { BunPlugin } from 'bun';
import { product } from '../packages/client/src/product.ts';
import { assertArtifactPrivacy } from './artifact-privacy.ts';

/** The one key the installer pins, from the product's own description: the raw Ed25519 point. */
function embeddedReleaseKey(): string {
  const [pem, ...others] = Object.values(product.publicKeys);
  // The installer holds one key; while two sign, the release that replaces the key decides which.
  if (pem === undefined || others.length > 0)
    throw new Error(
      'the product description must name exactly one release key for the installer',
    );
  const { x } = createPublicKey(pem).export({ format: 'jwk' });
  if (x === undefined) throw new Error('the release key is not an Ed25519 public key');
  return x;
}

export const RELEASE_PUBLIC_KEY = embeddedReleaseKey();
export const HEREDOC_DELIMITER = '__STITCHWIRE_INSTALLER_EOF__';
const KEY_LINE_PATTERN = /^RELEASE_PUBLIC_KEY='([A-Za-z0-9_-]{43})'$/gm;

function canonicalPath(path: string): string {
  try {
    return realpathSync(path);
  } catch {
    return resolve(path);
  }
}

/** Rejects any third-party, workspace, or escaping relative import inside `scripts/installer/`. */
export function createZeroThirdPartyPlugin(root: string, entrypoint?: string): BunPlugin {
  const installerRoot = canonicalPath(resolve(root, 'scripts', 'installer'));
  const expectedEntry = entrypoint === undefined ? null : canonicalPath(entrypoint);
  return {
    name: 'installer-zero-third-party',
    setup(build) {
      build.onResolve({ filter: /.*/ }, (args) => {
        if (args.importer === '') {
          const entryResolved = canonicalPath(
            resolve(args.resolveDir || root, args.path),
          );
          if (
            (expectedEntry !== null && entryResolved === expectedEntry) ||
            entryResolved.startsWith(`${installerRoot}/`)
          ) {
            return undefined;
          }
          throw new Error(
            `Installer entry must live inside scripts/installer/ (got: ${args.path})`,
          );
        }
        if (args.path.startsWith('node:')) {
          return { path: args.path, external: true };
        }
        if (args.path.startsWith('./') || args.path.startsWith('../')) {
          const resolvedPath = canonicalPath(resolve(args.resolveDir, args.path));
          if (
            resolvedPath !== installerRoot &&
            !resolvedPath.startsWith(`${installerRoot}/`)
          ) {
            throw new Error(
              `Installer source may only import modules inside scripts/installer/ or node:* built-ins (blocked: ${args.path} from ${args.importer})`,
            );
          }
          return undefined;
        }
        throw new Error(
          `Installer source must not import third-party or workspace packages (blocked: ${args.path} from ${args.importer})`,
        );
      });
    },
  };
}

function renderShim(bundleJs: string): string {
  const normalizedBundle = bundleJs.endsWith('\n') ? bundleJs : `${bundleJs}\n`;
  return `#!/usr/bin/env bash
# StitchWire standalone runtime installer — idempotent, integrity-checked, zero external deps beyond bash and Bun:
#   curl -fsSL https://github.com/max-listov/stitchwire/releases/latest/download/install.sh | bash
#
# Generated from scripts/installer/ by \`bun run build:installer\`. Do not edit directly.
#
# Installs the standalone \`stitchwire\` runtime into $STITCHWIRE_PREFIX/bin/stitchwire
# (default ~/.local/bin/stitchwire) and, on macOS, places its native lock-identity sidecar at
# $STITCHWIRE_PREFIX/native/darwin-<arch>.node. With \`--with-macos-app\` on macOS, also verifies and
# installs the signed \`StitchWire.app\` bundle into $STITCHWIRE_APP_DIR/StitchWire.app
# (default ~/Applications/StitchWire.app). Re-running on an up-to-date machine fetches only
# the signed checksum list and manifest and changes no files.
#
# The release signer authenticates SHA256SUMS with Ed25519. Its public key ships in this installer,
# independently of the asset mirror; \`--pubkey <file>\` verifies against an external SPKI PEM Ed25519
# public key instead. The checksum list covers manifest.json, install.sh and every published artifact.
# Every file is downloaded and checked, and the new runtime answers \`--version\` from a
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
# \`--with-macos-app\` on macOS additionally requires tar, codesign, plutil and ditto.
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
#   STITCHWIRE_BUN           Explicit path to bun executable (default: \`bun\` on PATH, then ~/.bun/bin/bun)
set -euo pipefail
RELEASE_PUBLIC_KEY='${RELEASE_PUBLIC_KEY}'

die() { printf '%s\\n' "$1" >&2; exit 1; }

# The whole script is one function called on its last line, so a download cut short runs nothing.
main() {
  local bun="\${STITCHWIRE_BUN:-$(command -v bun 2>/dev/null || true)}"
  if [ -z "$bun" ] && [ -n "\${HOME:-}" ] && [ -f "\${HOME}/.bun/bin/bun" ] && [ -x "\${HOME}/.bun/bin/bun" ]; then
    bun="\${HOME}/.bun/bin/bun"
  fi
  [ -n "$bun" ] || die "bun not found: install it first (https://bun.sh) or set STITCHWIRE_BUN"
  [ -f "$bun" ] && [ -x "$bun" ] || die "bun executable not found or not executable: \${bun}"

  STITCHWIRE_RELEASE_PUBLIC_KEY="$RELEASE_PUBLIC_KEY" exec "$bun" --no-install - -- "$@" <<'${HEREDOC_DELIMITER}'
${normalizedBundle}${HEREDOC_DELIMITER}
}

main "$@"
`;
}

function assertBashSyntax(filePath: string): void {
  const checked = Bun.spawnSync(['/bin/bash', '-n', filePath], {
    stdout: 'pipe',
    stderr: 'pipe',
  });
  if (checked.exitCode !== 0) {
    const detail = checked.stderr.toString().trim();
    throw new Error(
      `bash syntax check failed for ${filePath}: ${detail || 'non-zero exit'}`,
    );
  }
}

export async function buildInstallerScript(
  root: string,
  entrypoint = join(root, 'scripts', 'installer', 'entry.ts'),
): Promise<string> {
  if (!/^[A-Za-z0-9_-]{43}$/.test(RELEASE_PUBLIC_KEY)) {
    throw new Error(
      'RELEASE_PUBLIC_KEY must be a 43-character base64url Ed25519 JWK x coordinate',
    );
  }

  const canonicalRoot = canonicalPath(root);
  const canonicalEntry = canonicalPath(entrypoint);
  const result = await Bun.build({
    entrypoints: [canonicalEntry],
    root: canonicalRoot,
    target: 'bun',
    format: 'esm',
    splitting: false,
    minify: false,
    plugins: [createZeroThirdPartyPlugin(canonicalRoot, canonicalEntry)],
  });

  if (!result.success) {
    const detail = result.logs.map((log) => String(log)).join('\n');
    throw new Error(`Installer build failed:\n${detail}`);
  }

  const [entry] = result.outputs;
  if (result.outputs.length !== 1 || entry?.kind !== 'entry-point') {
    throw new Error('Installer build must emit exactly one entry-point JS bundle');
  }

  const bundleText = (await entry.text())
    .replaceAll(canonicalRoot, '<stitchwire-source>')
    .replaceAll(root, '<stitchwire-source>');
  if (new RegExp(`^${HEREDOC_DELIMITER}$`, 'm').test(bundleText)) {
    throw new Error(
      `Installer JS bundle must not contain heredoc delimiter ${HEREDOC_DELIMITER}`,
    );
  }
  if (bundleText.includes(RELEASE_PUBLIC_KEY)) {
    throw new Error(
      'RELEASE_PUBLIC_KEY must not be duplicated inside the installer JS bundle',
    );
  }

  const script = renderShim(bundleText);
  const keyLineMatches = [...script.matchAll(KEY_LINE_PATTERN)];
  if (keyLineMatches.length !== 1 || keyLineMatches[0]?.[1] !== RELEASE_PUBLIC_KEY) {
    throw new Error(
      `Generated contrib/install.sh must contain RELEASE_PUBLIC_KEY declaration exactly once (found ${keyLineMatches.length})`,
    );
  }
  const literalOccurrences = script.split(RELEASE_PUBLIC_KEY).length - 1;
  if (literalOccurrences !== 1) {
    throw new Error(
      `Generated contrib/install.sh must contain the public key literal exactly once (found ${literalOccurrences})`,
    );
  }

  const scratch = mkdtempSync(join(tmpdir(), 'stitchwire-installer-build-'));
  try {
    const probePath = join(scratch, 'install.sh');
    writeFileSync(probePath, script, { mode: 0o755 });
    await assertArtifactPrivacy(probePath);
    assertBashSyntax(probePath);
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }

  return script;
}

export async function checkInstallerScript(
  root: string,
  targetPath = join(root, 'contrib', 'install.sh'),
): Promise<void> {
  const expected = await buildInstallerScript(root);
  let info: ReturnType<typeof lstatSync>;
  try {
    info = lstatSync(targetPath);
  } catch (cause) {
    throw new Error(
      `Missing generated installer at ${targetPath}; run \`bun run build:installer\``,
      {
        cause,
      },
    );
  }
  if (!info.isFile()) {
    throw new Error(`${targetPath} must be a regular file`);
  }
  const mode = info.mode & 0o7777;
  if (mode !== 0o755) {
    throw new Error(
      `${targetPath} has mode ${mode.toString(8).padStart(4, '0')}, expected 0755; run \`bun run build:installer\``,
    );
  }
  const actual = await Bun.file(targetPath).text();
  if (actual !== expected) {
    throw new Error(
      `${targetPath} is out of date with scripts/installer/; run \`bun run build:installer\``,
    );
  }
  assertBashSyntax(targetPath);
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  const checkOnly = args.includes('--check');
  const unknown = args.filter((arg) => arg !== '--check');
  if (unknown.length > 0) {
    throw new Error(
      `Usage: bun scripts/build-installer.ts [--check] (unknown: ${unknown.join(', ')})`,
    );
  }

  const root = resolve(import.meta.dir, '..');
  const targetPath = join(root, 'contrib', 'install.sh');

  if (checkOnly) {
    await checkInstallerScript(root, targetPath);
    console.log(
      '✓ contrib/install.sh matches scripts/installer/ (mode 0755, bash -n ok)',
    );
  } else {
    const script = await buildInstallerScript(root);
    await Bun.write(targetPath, script);
    await chmod(targetPath, 0o755);
    assertBashSyntax(targetPath);
    console.log(
      `✓ contrib/install.sh (${(Buffer.byteLength(script, 'utf8') / 1024).toFixed(1)} KB)`,
    );
  }
}
