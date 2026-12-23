import { describe, expect, test } from 'bun:test';
import {
  chmodSync,
  copyFileSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { assertArtifactPrivacy } from '../scripts/artifact-privacy.ts';
import {
  buildInstallerScript,
  checkInstallerScript,
  createZeroThirdPartyPlugin,
  HEREDOC_DELIMITER,
  RELEASE_PUBLIC_KEY,
} from '../scripts/build-installer.ts';
import { releasePublicKey } from '../scripts/release-signature.ts';

const ROOT = resolve(import.meta.dir, '..');
const GENERATED_PATH = join(ROOT, 'contrib', 'install.sh');

describe('standalone installer build and integrity checks', () => {
  test('buildInstallerScript is byte-for-byte deterministic and matches contrib/install.sh', async () => {
    const first = await buildInstallerScript(ROOT);
    const second = await buildInstallerScript(ROOT);
    expect(first).toBe(second);

    const committed = readFileSync(GENERATED_PATH, 'utf8');
    expect(committed).toBe(first);
    await expect(checkInstallerScript(ROOT, GENERATED_PATH)).resolves.toBeUndefined();

    // CLI `--check` mode exits 0 cleanly on the committed artifact.
    const checked = Bun.spawnSync(
      ['bun', join(ROOT, 'scripts', 'build-installer.ts'), '--check'],
      {
        stdout: 'pipe',
        stderr: 'pipe',
      },
    );
    expect({ exitCode: checked.exitCode, stderr: checked.stderr.toString() }).toEqual({
      exitCode: 0,
      stderr: '',
    });
  });

  test('contrib/install.sh meets mode, bash syntax, single-trust-root, privacy and zero-legacy invariants', async () => {
    const info = lstatSync(GENERATED_PATH);
    expect(info.isFile()).toBe(true);
    expect(info.mode & 0o7777).toBe(0o755);

    const syntax = Bun.spawnSync(['/bin/bash', '-n', GENERATED_PATH], {
      stdout: 'pipe',
      stderr: 'pipe',
    });
    expect({ exitCode: syntax.exitCode, stderr: syntax.stderr.toString() }).toEqual({
      exitCode: 0,
      stderr: '',
    });

    const content = readFileSync(GENERATED_PATH, 'utf8');
    expect(content.startsWith('#!/usr/bin/env bash\n')).toBe(true);
    expect(content).toContain('set -euo pipefail\n');
    expect(content).toContain('exec "$bun" --no-install - -- "$@"');
    expect(content.trimEnd().endsWith('main "$@"')).toBe(true);

    // Single trust root: RELEASE_PUBLIC_KEY appears once at column 0 and NEVER inside JS payload.
    const keyMatches = [
      ...content.matchAll(/^RELEASE_PUBLIC_KEY='([A-Za-z0-9_-]{43})'$/gm),
    ];
    expect(keyMatches).toHaveLength(1);
    expect(keyMatches[0]?.[1]).toBe(RELEASE_PUBLIC_KEY);
    expect(releasePublicKey()).toBe(RELEASE_PUBLIC_KEY);
    expect(content.split(RELEASE_PUBLIC_KEY).length - 1).toBe(1);

    const heredocStart = content.indexOf(`<<'${HEREDOC_DELIMITER}'\n`);
    expect(heredocStart).toBeGreaterThan(0);
    const jsPayload = content.slice(heredocStart);
    expect(jsPayload).not.toContain(RELEASE_PUBLIC_KEY);

    // No checkout root paths, user home paths, secrets, or unsigned 0.58.0 exemption.
    expect(content).not.toContain(ROOT);
    expect(content).not.toContain('0.58.0');
    expect(content).not.toContain('6a421ba23c4c3dff');
    await expect(assertArtifactPrivacy(GENERATED_PATH)).resolves.toBeUndefined();
  });

  test('checkInstallerScript fails closed on drifted bytes, wrong mode, or missing file without mutating target', async () => {
    const scratch = mkdtempSync(join(tmpdir(), 'stitchwire-build-check-'));
    try {
      const missing = join(scratch, 'absent.sh');
      await expect(checkInstallerScript(ROOT, missing)).rejects.toThrow(
        'Missing generated installer',
      );

      const wrongMode = join(scratch, 'wrong-mode.sh');
      copyFileSync(GENERATED_PATH, wrongMode);
      chmodSync(wrongMode, 0o644);
      await expect(checkInstallerScript(ROOT, wrongMode)).rejects.toThrow(
        'expected 0755',
      );
      expect(lstatSync(wrongMode).mode & 0o7777).toBe(0o644);

      const drifted = join(scratch, 'drifted.sh');
      const driftedText = `${readFileSync(GENERATED_PATH, 'utf8')}# drift\n`;
      writeFileSync(drifted, driftedText);
      // Set apart from the write: a creation mode passes through the caller's umask.
      chmodSync(drifted, 0o755);
      await expect(checkInstallerScript(ROOT, drifted)).rejects.toThrow('out of date');
      expect(readFileSync(drifted, 'utf8')).toBe(driftedText);
    } finally {
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  test('zeroThirdPartyPlugin allows node:* and relative scripts/installer/ imports and blocks everything else', async () => {
    const scratch = mkdtempSync(join(tmpdir(), 'stitchwire-plugin-'));
    try {
      const installerDir = join(scratch, 'scripts', 'installer');
      mkdirSync(installerDir, { recursive: true });
      writeFileSync(
        join(scratch, 'scripts', 'outside.ts'),
        'export const outside = 1;\n',
      );
      writeFileSync(join(installerDir, 'helper.ts'), 'export const helper = 2;\n');

      // Positive control: relative import within scripts/installer + node:* built-in.
      const okEntry = join(installerDir, 'ok.ts');
      writeFileSync(
        okEntry,
        "import { join } from 'node:path';\nimport { helper } from './helper.ts';\nconsole.log(join('a', String(helper)));\n",
      );
      const okBuild = await Bun.build({
        entrypoints: [okEntry],
        root: scratch,
        target: 'bun',
        format: 'esm',
        splitting: false,
        minify: false,
        plugins: [createZeroThirdPartyPlugin(scratch, okEntry)],
      });
      expect(okBuild.success).toBe(true);

      // Negative control 1: bare third-party specifier is blocked.
      const bareEntry = join(installerDir, 'bare.ts');
      writeFileSync(bareEntry, "import { z } from 'zod';\nconsole.log(z);\n");
      const bareBuild = await Bun.build({
        entrypoints: [bareEntry],
        root: scratch,
        target: 'bun',
        format: 'esm',
        splitting: false,
        minify: false,
        plugins: [createZeroThirdPartyPlugin(scratch, bareEntry)],
      }).catch((err: unknown) => ({ success: false, logs: [err] }));
      expect(bareBuild.success).toBe(false);

      // Negative control 2: relative import escaping scripts/installer/ is blocked.
      const escapeEntry = join(installerDir, 'escape.ts');
      writeFileSync(
        escapeEntry,
        "import { outside } from '../outside.ts';\nconsole.log(outside);\n",
      );
      const escapeBuild = await Bun.build({
        entrypoints: [escapeEntry],
        root: scratch,
        target: 'bun',
        format: 'esm',
        splitting: false,
        minify: false,
        plugins: [createZeroThirdPartyPlugin(scratch, escapeEntry)],
      }).catch((err: unknown) => ({ success: false, logs: [err] }));
      expect(escapeBuild.success).toBe(false);
    } finally {
      rmSync(scratch, { recursive: true, force: true });
    }
  });
});
