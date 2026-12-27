import { existsSync, readFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { networkInterfaces } from 'node:os';
import type { FleetTrust } from '../../../contracts/src/fleet/bundle.ts';
import { ownAddress } from '../broker/own-address.ts';
import { createOwnCertificate } from '../broker/own-certificate.ts';
import { readBrokerObservation } from '../cli/doctor-read.ts';
import { BrokerConfigSchema } from '../config/broker.ts';
import { ensureStateDir, loadBrokerConfig, loadNodeConfig } from '../config/io.ts';
import { writePrivateText } from '../config/private-file.ts';
import type { OpenedBundle } from '../fleet/bundle.ts';
import { applyBrokerTables } from '../fleet/projection.ts';
import { asJson, type Json } from '../json.ts';
import { changing, keptEdition, rawJson, writeJson } from './fleet.ts';
import { keepEdition } from './node.ts';
import type { ConnectPlace } from './place.ts';
import { ConnectRefusal } from './refusal.ts';

/** Every interface of the machine. Where the kernel has no IPv6, `::` cannot be bound at all. */
const anyInterface = (): string =>
  Object.values(networkInterfaces()).some((entries) =>
    entries?.some(({ family }) => family === 'IPv6'),
  )
    ? '::'
    : '0.0.0.0';

const isFree = (host: string, port: number): Promise<boolean> =>
  new Promise((resolve) => {
    const probe = createServer();
    probe.once('error', () => resolve(false));
    probe.listen(port, host, () => probe.close(() => resolve(true)));
  });

/**
 * Where this broker listens. The node beside it learns that first, so an interrupted step is continued
 * on the same port; after that the configuration of the broker says it.
 */
export async function brokerPort({
  files,
  ports,
}: ConnectPlace): Promise<{ host: string; port: number }> {
  if (existsSync(files.brokerConfig)) {
    const { host, port } = loadBrokerConfig(files.brokerConfig);
    return { host, port };
  }
  const host = anyInterface();
  if (existsSync(files.nodeConfig)) {
    const url = loadNodeConfig(files.nodeConfig).brokers[0]?.url;
    if (url !== undefined) return { host, port: Number(new URL(url).port) };
  }
  for (const port of ports) if (await isFree(host, port)) return { host, port };
  throw new ConnectRefusal(
    'service-failed',
    `Other programs hold the ports ${ports.join(', ')}, and the broker needs one.`,
  );
}

/** The certificate of the broker, made once. It is written after its key, so it never stands alone. */
export function ensureCertificate({ files }: ConnectPlace): string {
  if (!existsSync(files.certificate)) {
    const { certificate, key } = createOwnCertificate();
    ensureStateDir(files.certificateKey);
    writePrivateText(files.certificateKey, key);
    writePrivateText(files.certificate, certificate);
  }
  return readFileSync(files.certificate, 'utf8');
}

type Admitted = readonly { id: string; tokenSha256: string }[];

/** Which of these names a machine is connected under now, asked of the broker that runs here. */
async function namesInUse(
  place: ConnectPlace,
  names: readonly string[],
): Promise<string[]> {
  if (names.length === 0) return [];
  const { url, certificate } = ownAddress(loadBrokerConfig(place.files.brokerConfig));
  const { nodes } = await readBrokerObservation(url, certificate);
  return names.filter((name) =>
    nodes.some(({ nodeId, online }) => nodeId === name && online),
  );
}

/**
 * The roster of the broker with these nodes in it, and the rights of the edition it keeps. A machine that
 * lost its token comes back under its name; one that is connected now keeps the name, and is answered.
 */
export function admitNodes(
  place: ConnectPlace,
  trust: FleetTrust,
  admitted: Admitted,
  listening?: { host: string; port: number },
): Promise<string[]> {
  const { files } = place;
  return changing(files.brokerConfig, async () => {
    const edition = keptEdition(files.brokerCopy, trust);
    if (!edition?.manifest)
      throw new ConnectRefusal('failed', 'The broker has not the settings of its fleet.');
    const before = rawJson(files.brokerConfig) ?? {};
    const rows = Array.isArray(before.nodes) ? before.nodes.map(asJson) : [];
    const digests = new Map(admitted.map(({ id, tokenSha256 }) => [id, tokenSha256]));
    const holds = (row: Json, digest: string | undefined) =>
      Array.isArray(row.tokenSha256s) && row.tokenSha256s.includes(digest);
    const known = rows.filter((row) => digests.has(String(row.id)));
    const replaced = known.filter((row) => !holds(row, digests.get(String(row.id))));
    const taken = await namesInUse(
      place,
      replaced.map((row) => String(row.id)),
    );
    const kept = rows.filter(
      (row) => !replaced.includes(row) || taken.includes(String(row.id)),
    );
    const added = admitted
      .filter(({ id }) => !kept.some((row) => row.id === id))
      .map(({ id, tokenSha256 }) => ({ id, tokenSha256s: [tokenSha256] }));
    const base = {
      auditPath: files.audit,
      tls: { certificate: files.certificate, key: files.certificateKey },
      ...listening,
      ...before,
      nodes: [...kept, ...added],
      fleet: { copy: files.brokerCopy, ...asJson(before.fleet), trust },
    };
    const config = applyBrokerTables(base, edition.manifest);
    BrokerConfigSchema.parse(config);
    writeJson(files.brokerConfig, config);
    return taken;
  });
}

export const keepAtBroker = (
  place: ConnectPlace,
  trust: FleetTrust,
  opened: OpenedBundle,
): void => keepEdition(place.files.brokerCopy, trust, opened, opened.bundle);
