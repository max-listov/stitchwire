/**
 * One-shot migration of a Linux machine installation from the legacy account layout
 * (`~/.config/stitchwire`, `~/.local/share/stitchwire`, `~/.local/state/stitchwire`,
 * `~/.cache/stitchwire`) to the Linux machine folders (`programFolders({ name: 'stitchwire',
 * kind: 'machine' })`: `/etc/stitchwire`, `/var/lib/stitchwire`, `/var/lib/stitchwire/state`,
 * `/var/cache/stitchwire`).
 *
 * Uses StitchKit's `moveProgramFolders`: every file is copied and compared byte-for-byte before the
 * old folder is moved into `<state>/moved` for `keepDays` (30 by default). There is no dual-read
 * after migration. Any internal config references (`broker.json` `auditPath`/`fleet.copy`,
 * `node.json` `agentSocket`/`fleet.copy`/`fleet.sources`) that pointed inside the old layout are
 * rewritten to the new machine paths and validated against the configuration schemas before writing.
 */

import { existsSync, lstatSync, readdirSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { parseJsonBytes, readRegularFileSync, writeFileAtomic } from 'stitchkit/files';
import {
  type MovedProgramFolders,
  moveProgramFolders,
  programFolders,
} from 'stitchkit/program';
import { z } from 'zod';
import { BrokerConfigSchema } from '../config/broker.ts';
import { MAX_CONFIG_FILE_BYTES } from '../config/io.ts';
import { NodeConfigSchema } from '../config/node.ts';

const PRODUCT = 'stitchwire';

const JsonObjectSchema = z.record(z.string(), z.unknown());

export interface MigrateMachineFoldersOptions {
  /** Legacy account home directory containing `.config/stitchwire`, etc. Defaults to `os.homedir()`. */
  readonly sourceHome?: string;
  /** Alternate machine root for isolated tests (defaults to `/`). */
  readonly targetRoot?: string;
  /** How long moved source directories remain in `<state>/moved` before cleanup. Defaults to 30 days. */
  readonly keepDays?: number;
}

export interface MigratedMachineFolders extends MovedProgramFolders {
  readonly folders: {
    readonly config: string;
    readonly data: string;
    readonly state: string;
    readonly cache: string;
  };
  readonly updatedConfigs: readonly string[];
}

function remapPath(
  value: string,
  replacements: readonly (readonly [from: string, to: string])[],
): string {
  for (const [from, to] of replacements) {
    if (value === from) return to;
    if (value.startsWith(`${from}/`)) return `${to}${value.slice(from.length)}`;
  }
  return value;
}

async function rewriteConfigPaths(
  filePath: string,
  kind: 'node' | 'broker',
  replacements: readonly (readonly [from: string, to: string])[],
): Promise<boolean> {
  if (!existsSync(filePath)) return false;
  const raw = JsonObjectSchema.parse(
    parseJsonBytes(readRegularFileSync(filePath, { limit: MAX_CONFIG_FILE_BYTES })),
  );
  let changed = false;
  const next: Record<string, unknown> = { ...raw };

  const rewriteStringField = (target: Record<string, unknown>, key: string): void => {
    const current = target[key];
    if (typeof current !== 'string') return;
    const remapped = remapPath(current, replacements);
    if (remapped !== current) {
      target[key] = remapped;
      changed = true;
    }
  };

  if (kind === 'broker') {
    rewriteStringField(next, 'auditPath');
  } else {
    rewriteStringField(next, 'agentSocket');
  }

  if (
    typeof next.fleet === 'object' &&
    next.fleet !== null &&
    !Array.isArray(next.fleet)
  ) {
    const fleet: Record<string, unknown> = { ...JsonObjectSchema.parse(next.fleet) };
    rewriteStringField(fleet, 'copy');
    if (Array.isArray(fleet.sources)) {
      const remappedSources = fleet.sources.map((entry) => {
        if (typeof entry !== 'string') return entry;
        const remapped = remapPath(entry, replacements);
        if (remapped !== entry) changed = true;
        return remapped;
      });
      fleet.sources = remappedSources;
    }
    next.fleet = fleet;
  }

  if (!changed) return false;

  if (kind === 'broker') BrokerConfigSchema.parse(next);
  else NodeConfigSchema.parse(next);

  await writeFileAtomic(filePath, `${JSON.stringify(next, null, 2)}\n`, { mode: 0o600 });
  return true;
}

function hasMovableEntries(dirPath: string): boolean {
  if (!existsSync(dirPath)) return false;
  const info = lstatSync(dirPath);
  if (info.isFile() || info.isSymbolicLink()) return true;
  if (!info.isDirectory()) return false;
  for (const name of readdirSync(dirPath)) {
    const child = lstatSync(join(dirPath, name));
    if (child.isFile() || child.isDirectory() || child.isSymbolicLink()) return true;
  }
  return false;
}

/**
 * Moves legacy user-home StitchWire directories into the Linux machine layout once and updates any
 * internal paths stored inside `node.json` or `broker.json`. Stop running services first.
 */
export async function migrateMachineFolders(
  options: MigrateMachineFoldersOptions = {},
): Promise<MigratedMachineFolders> {
  const sourceHome = options.sourceHome ?? homedir();
  const legacy = programFolders({ name: PRODUCT, kind: 'user', root: sourceHome });
  const target = programFolders({
    name: PRODUCT,
    kind: 'machine',
    ...(options.targetRoot !== undefined && { root: options.targetRoot }),
  });

  const candidateMoves = [
    { from: legacy.config, to: target.config },
    { from: legacy.data, to: target.data },
    { from: legacy.state, to: target.state },
    { from: legacy.cache, to: target.cache },
  ].filter((move) => hasMovableEntries(move.from));

  const outcome = await moveProgramFolders({
    folders: target,
    moves: candidateMoves,
    ...(options.keepDays !== undefined && { keepDays: options.keepDays }),
  });

  const replacements: readonly (readonly [string, string])[] = [
    [legacy.config, target.config],
    [legacy.state, target.state],
    [legacy.data, target.data],
    [legacy.cache, target.cache],
  ];

  const updatedConfigs: string[] = [];
  const brokerPath = join(target.config, 'broker.json');
  if (await rewriteConfigPaths(brokerPath, 'broker', replacements)) {
    updatedConfigs.push(brokerPath);
  }
  const nodePath = join(target.config, 'node.json');
  if (await rewriteConfigPaths(nodePath, 'node', replacements)) {
    updatedConfigs.push(nodePath);
  }

  return {
    ...outcome,
    folders: {
      config: target.config,
      data: target.data,
      state: target.state,
      cache: target.cache,
    },
    updatedConfigs,
  };
}
