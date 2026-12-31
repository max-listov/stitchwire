/**
 * Pure manifest mutation, drift detection and source resolution for `stitchwire fleet namespace`.
 */

import { existsSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { readJsonOnce } from 'stitchkit/files';
import {
  type FleetManifest,
  FleetManifestSchema,
} from '../../../contracts/src/fleet/manifest.ts';
import {
  expandFleetSourceManifest,
  type FleetSourceManifest,
  FleetSourceManifestSchema,
} from '../../../contracts/src/fleet/source-manifest.ts';
import { ServiceNamespaceSchema } from '../../../contracts/src/service/declaration.ts';
import { anyJson, MAX_CONFIG_FILE_BYTES } from '../config/io.ts';
import type { NodeConfig } from '../config/node.ts';
import { type OpenedBundle, openBundle } from '../fleet/bundle.ts';
import { sortedDeep } from '../json.ts';
import { fail } from './io.ts';

/** Two service-name prefixes overlap when one starts with the other (`owner.` vs `owner.sub.`). */
function serviceNamespacesOverlap(left: string, right: string): boolean {
  return left.startsWith(right) || right.startsWith(left);
}

function canonicalJson(value: unknown): string {
  return JSON.stringify(sortedDeep(value));
}

/**
 * Pure manifest mutation for `fleet namespace add|remove`. Validates prefix syntax, node
 * membership, overlap refusal, and the complete resulting `FleetSourceManifestSchema` while
 * preserving authored `topicRules` on disk.
 */
export function mutateServiceNamespace(
  manifest: FleetSourceManifest,
  operation: 'add' | 'remove',
  nodeId: string,
  prefix: string,
): { readonly changed: boolean; readonly manifest: FleetSourceManifest } {
  const parsedPrefix = ServiceNamespaceSchema.safeParse(prefix);
  if (!parsedPrefix.success) {
    const issue = parsedPrefix.error.issues[0]?.message ?? 'invalid service namespace';
    throw new Error(`'${prefix}' is not a valid service namespace: ${issue}`);
  }
  if (!Object.hasOwn(manifest.members, nodeId)) {
    throw new Error(`'${nodeId}' is not a member of the fleet manifest`);
  }
  const current = manifest.serviceNamespaces[nodeId] ?? [];
  if (operation === 'add') {
    if (current.includes(prefix)) return { changed: false, manifest };
    const overlap = current.find((existing) =>
      serviceNamespacesOverlap(existing, prefix),
    );
    if (overlap !== undefined) {
      throw new Error(
        `service namespace '${prefix}' overlaps existing namespace '${overlap}' on '${nodeId}'`,
      );
    }
    const nextNamespaces = {
      ...manifest.serviceNamespaces,
      [nodeId]: [...current, prefix].sort(),
    };
    const validated = FleetSourceManifestSchema.parse({
      ...manifest,
      serviceNamespaces: nextNamespaces,
    });
    return { changed: true, manifest: validated };
  }
  if (!current.includes(prefix)) return { changed: false, manifest };
  const remaining = current.filter((existing) => existing !== prefix);
  const nextNamespaces = { ...manifest.serviceNamespaces };
  if (remaining.length === 0) delete nextNamespaces[nodeId];
  else nextNamespaces[nodeId] = remaining;
  const validated = FleetSourceManifestSchema.parse({
    ...manifest,
    serviceNamespaces: nextNamespaces,
  });
  return { changed: true, manifest: validated };
}

export function openKeptBundle(
  fleet: NonNullable<NodeConfig['fleet']>,
): OpenedBundle | null {
  const reading = readJsonOnce(fleet.copy, anyJson, { limit: MAX_CONFIG_FILE_BYTES });
  if (reading.state === 'missing') return null;
  if (reading.state !== 'read') fail(`${fleet.copy}: ${reading.detail}`);
  const opening = openBundle(reading.value, fleet.trust, { requireFull: false });
  if (!opening.ok) fail(`${fleet.copy} is refused: ${opening.detail}`);
  return opening.opened;
}

function readManifestFile(path: string): FleetSourceManifest {
  const reading = readJsonOnce(path, anyJson, { limit: MAX_CONFIG_FILE_BYTES });
  if (reading.state !== 'read')
    fail(`${path}: ${reading.state === 'missing' ? 'no such file' : reading.detail}`);
  const parsed = FleetSourceManifestSchema.safeParse(reading.value);
  if (!parsed.success)
    fail(
      `${path} is not a valid fleet manifest:\n${parsed.error.issues
        .map(
          (issue) =>
            `  ${issue.path.map(String).join('.') || '(root)'}: ${issue.message}`,
        )
        .join('\n')}`,
    );
  return parsed.data;
}

/**
 * Compares a mutable manifest file against the full manifest embedded in the signed `fleet.copy`.
 * Returns human-readable descriptions of every difference so `fleet namespace` refuses to sign
 * a stale local file that would silently drop changes already published in a newer signed edition.
 */
function describeManifestDrift(
  fileManifest: FleetManifest,
  keptManifest: NonNullable<OpenedBundle['manifest']>,
): string[] {
  const diffs: string[] = [];
  const sections: Array<
    [
      'members' | 'topics' | 'topicNamespaces',
      Record<string, unknown>,
      Record<string, unknown>,
    ]
  > = [
    ['members', fileManifest.members, keptManifest.members],
    ['topics', fileManifest.topics, keptManifest.topics],
    ['topicNamespaces', fileManifest.topicNamespaces, keptManifest.topicNamespaces],
  ];
  for (const [section, fileMap, keptMap] of sections) {
    const keys = new Set([...Object.keys(fileMap), ...Object.keys(keptMap)]);
    for (const key of [...keys].sort()) {
      const f = fileMap[key];
      const k = keptMap[key];
      if (canonicalJson(f) !== canonicalJson(k)) {
        if (f === undefined)
          diffs.push(`${section}.${key} (present in kept edition, missing in file)`);
        else if (k === undefined)
          diffs.push(`${section}.${key} (present in file, missing in kept edition)`);
        else diffs.push(`${section}.${key} (values differ)`);
      }
    }
  }
  const nsNodes = new Set([
    ...Object.keys(fileManifest.serviceNamespaces),
    ...Object.keys(keptManifest.serviceNamespaces),
  ]);
  for (const node of [...nsNodes].sort()) {
    const f = [...(fileManifest.serviceNamespaces[node] ?? [])].sort();
    const k = [...(keptManifest.serviceNamespaces[node] ?? [])].sort();
    if (canonicalJson(f) !== canonicalJson(k)) {
      diffs.push(
        `serviceNamespaces.${node} (kept=[${k.join(', ')}] vs file=[${f.join(', ')}])`,
      );
    }
  }
  const sortAccess = (entries: readonly unknown[]) =>
    entries.map((entry) => canonicalJson(entry)).sort();
  if (
    canonicalJson(sortAccess(fileManifest.access)) !==
    canonicalJson(sortAccess(keptManifest.access))
  ) {
    diffs.push(
      `access (kept=${keptManifest.access.length} entry/entries vs file=${fileManifest.access.length})`,
    );
  }
  return diffs;
}

/**
 * Resolves where the mutable fleet manifest comes from:
 * 1. explicit `--manifest <path>`;
 * 2. local-first `fleet/fleet-access.json` beside `node.json` when present;
 * 3. the verified full manifest embedded in `fleet.copy`.
 *
 * When a file on disk is used alongside a signed full `fleet.copy`, verifies they match so a
 * stale local file never silently overwrites newer signed grants or namespaces.
 */
export function resolveManifestSource(
  explicitManifest: string | undefined,
  nodeConfigPath: string,
  kept: OpenedBundle | null,
): { readonly manifest: FleetSourceManifest; readonly manifestPath: string | null } {
  const verifyAgainstKept = (manifest: FleetSourceManifest, path: string): void => {
    if (kept?.manifest == null) return;
    const expanded: FleetManifest = expandFleetSourceManifest(manifest);
    const diffs = describeManifestDrift(expanded, kept.manifest);
    if (diffs.length > 0) {
      fail(
        `refusing to sign stale manifest ${path}: diverges from signed edition ${kept.serial} (${diffs.join('; ')}); reconcile ${path} with the kept bundle first`,
        'MANIFEST_DRIFT',
        'refused',
      );
    }
  };
  if (explicitManifest !== undefined) {
    const manifest = readManifestFile(explicitManifest);
    verifyAgainstKept(manifest, explicitManifest);
    return { manifest, manifestPath: explicitManifest };
  }
  const localStoreManifest = join(dirname(nodeConfigPath), 'fleet', 'fleet-access.json');
  if (existsSync(localStoreManifest)) {
    const manifest = readManifestFile(localStoreManifest);
    verifyAgainstKept(manifest, localStoreManifest);
    return { manifest, manifestPath: localStoreManifest };
  }
  if (kept?.manifest != null) {
    const parsed = FleetManifestSchema.safeParse(kept.manifest);
    if (!parsed.success)
      fail(
        `kept bundle manifest cannot be re-signed without member zones: ${parsed.error.issues[0]?.message ?? 'invalid manifest'}`,
      );
    return { manifest: parsed.data, manifestPath: null };
  }
  fail(
    'no full fleet manifest is available on this node: pass --manifest <path> or run on a full-copy signer node',
    'MANIFEST_UNAVAILABLE',
  );
}
