import { type ConnectAccess, placed } from '../../../contracts/src/connect/access.ts';
import type { FleetTrust } from '../../../contracts/src/fleet/bundle.ts';
import { freshToken } from '../cli/configuration.ts';
import { sha256 } from '../config/io.ts';
import { NodeConfigSchema } from '../config/node.ts';
import { type OpenedBundle, reduceBundle, tablesFor } from '../fleet/bundle.ts';
import { applyNodeTables } from '../fleet/projection.ts';
import { asJson, type Json } from '../json.ts';
import { assertOurs, changing, keptEdition, rawJson, writeJson } from './fleet.ts';
import type { ConnectPlace } from './place.ts';
import { ConnectRefusal } from './refusal.ts';

/** The profiles of an application on this machine: its programs stand in the home of this account. */
const profilesHere = (
  profiles: ConnectAccess['commands' | 'streams'],
  home: string,
): Json =>
  Object.fromEntries(
    Object.entries(profiles).map(([name, profile]) => {
      const { bin, ...rest } = asJson(profile);
      return [name, { bin: placed(String(bin), home), ...rest }];
    }),
  );

function withAccess(config: Json, access: ConnectAccess, home: string): Json {
  const services = asJson(config.services);
  const descriptors = Array.isArray(services.descriptors) ? services.descriptors : [];
  const declared = access.serviceDeclarations.map((path) => placed(path, home));
  return {
    ...config,
    allow: { ...asJson(config.allow), ...profilesHere(access.commands, home) },
    streams: { ...asJson(config.streams), ...profilesHere(access.streams, home) },
    services: { ...services, descriptors: [...new Set([...descriptors, ...declared])] },
  };
}

/** Keeps an edition unless a newer one is there. */
export function keepEdition(
  path: string,
  trust: FleetTrust,
  offered: OpenedBundle,
  bundle: unknown,
) {
  const kept = keptEdition(path, trust);
  if (kept === null || kept.serial < offered.serial) writeJson(path, bundle);
}

/**
 * This machine as a node of the fleet, dialling this broker. The token is made here and stays here; a
 * repeated step finds it again. The signed copy is written before the configuration that names it.
 */
export function writeNode(
  place: ConnectPlace,
  request: { name: string; trust: FleetTrust; access: ConnectAccess },
  opened: OpenedBundle,
  broker: { id: string; url: string; certificate: string },
): Promise<{ tokenSha256: string }> {
  const { files, home } = place;
  return changing(files.nodeConfig, () => {
    assertOurs(place, request.name, request.trust);
    const bundle = reduceBundle(opened, request.name);
    if (bundle === null)
      throw new ConnectRefusal(
        'invalid-request',
        `The fleet has no machine ${request.name}.`,
      );
    keepEdition(files.nodeCopy, request.trust, opened, bundle);
    const current = keptEdition(files.nodeCopy, request.trust);
    const tables = current && tablesFor(current, request.name);
    if (!tables)
      throw new ConnectRefusal(
        'invalid-request',
        `The fleet has no machine ${request.name}.`,
      );
    const before = rawJson(files.nodeConfig) ?? {};
    const [lane] = Array.isArray(before.brokers) ? before.brokers.map(asJson) : [];
    const token = typeof lane?.token === 'string' ? lane.token : freshToken();
    const base = {
      nodeId: request.name,
      agentSocket: files.agentSocket,
      ...before,
      brokers: [{ ...lane, ...broker, token }],
      fleet: { copy: files.nodeCopy, ...asJson(before.fleet), trust: request.trust },
    };
    const config = applyNodeTables(withAccess(base, request.access, home), tables);
    NodeConfigSchema.parse(config);
    writeJson(files.nodeConfig, config);
    return { tokenSha256: sha256(token) };
  });
}
