import type { ConnectAccess } from '../../../contracts/src/connect/access.ts';
import type { FleetBundle, FleetTrust } from '../../../contracts/src/fleet/bundle.ts';
import {
  FLEET_MANIFEST_VERSION,
  type FleetKeptManifest,
  FleetManifestSchema,
} from '../../../contracts/src/fleet/manifest.ts';
import { buildBundle, nextSerial } from '../fleet/bundle.ts';
import { sameTables } from '../fleet/projection.ts';
import {
  assertOurs,
  changing,
  ensureFleetKey,
  FLEET_KEY_ID,
  keptEdition,
  trustIn,
  writeJson,
} from './fleet.ts';
import type { ConnectPlace } from './place.ts';

const union = (...lists: readonly (readonly string[] | undefined)[]): string[] =>
  [...new Set(lists.flatMap((list) => list ?? []))].sort();

/** The manifest with these machines and rights added to what it has. Nothing is taken from it. */
function extended(
  before: FleetKeptManifest | null,
  signer: string,
  members: readonly string[],
  access: ConnectAccess,
): unknown {
  const everyone = union(Object.keys(before?.members ?? {}), members);
  const byCaller = new Map(
    before?.access.filter(({ to }) => to === '*').map((entry) => [entry.from, entry]),
  );
  const each = <T>(value: (name: string) => T) =>
    Object.fromEntries(everyone.map((name) => [name, value(name)]));
  return {
    version: FLEET_MANIFEST_VERSION,
    topics: {},
    topicNamespaces: {},
    ...before,
    members: each((name) => ({
      // The machine with the key keeps the whole; the others know only what concerns them.
      copy: name === signer ? 'full' : 'own',
      zone: 'inner',
      ...before?.members[name],
    })),
    access: [
      ...(before?.access.filter(({ to }) => to !== '*') ?? []),
      // Every machine is of one person, so a right is for all of them, the next one included.
      ...everyone.map((from) => {
        const had = byCaller.get(from);
        const commands = union(had?.commands, Object.keys(access.commands));
        const hasStreams = had?.stream ?? Object.keys(access.streams).length > 0;
        return {
          ...{ from, to: '*', peer: true },
          ...(commands.length > 0 && { commands }),
          ...(hasStreams && { stream: true }),
        };
      }),
    ],
    serviceNamespaces: Object.fromEntries(
      everyone
        .map(
          (name) =>
            [
              name,
              union(before?.serviceNamespaces[name], access.serviceNamespaces),
            ] as const,
        )
        .filter(([, prefixes]) => prefixes.length > 0),
    ),
  };
}

/**
 * The next edition of the fleet, on the machine that holds its key; the same one when nothing is new.
 * The key is written before the edition, so an interrupted first step leaves a key that is used again.
 */
export async function sign(
  place: ConnectPlace,
  request: { name: string; members: readonly string[]; access: ConnectAccess },
): Promise<{ trust: FleetTrust; bundle: FleetBundle }> {
  return changing(place.files.nodeConfig, () => {
    const privateKeyPem = ensureFleetKey(place);
    const trust = trustIn(privateKeyPem);
    assertOurs(place, request.name, trust);
    const kept = keptEdition(place.files.nodeCopy, trust);
    const manifest = FleetManifestSchema.parse(
      extended(
        kept?.manifest ?? null,
        request.name,
        [request.name, ...request.members],
        request.access,
      ),
    );
    if (kept !== null && sameTables(kept.manifest, manifest))
      return { trust, bundle: kept.bundle };
    const bundle = buildBundle({
      manifest,
      serial: nextSerial(kept?.serial ?? null),
      issuedAt: new Date().toISOString(),
      keyId: FLEET_KEY_ID,
      privateKeyPem,
    });
    writeJson(place.files.nodeCopy, bundle);
    return { trust, bundle };
  });
}
