/**
 * The fleet `connect` makes, as one machine sees it. It is an ordinary fleet: one signed manifest, one
 * broker, a slice for each node. Its trust names one key by a fixed id, and that is how a machine
 * of this fleet is told from one that somebody set up in another way, which is never changed.
 */

import { existsSync } from 'node:fs';
import { readJsonOnce, writeFileAtomicSync } from 'stitchkit/files';
import type { ConnectStanding } from '../../../contracts/src/connect/step.ts';
import {
  type FleetBundle,
  FleetBundleSchema,
  type FleetTrust,
} from '../../../contracts/src/fleet/bundle.ts';
import {
  anyJson,
  ensureStateDir,
  loadBrokerConfig,
  loadNodeConfig,
  MAX_CONFIG_FILE_BYTES,
} from '../config/io.ts';
import { writePrivateText } from '../config/private-file.ts';
import { withConfigLock } from '../config/transaction.ts';
import { type OpenedBundle, openBundle } from '../fleet/bundle.ts';
import { generateSigningKey, publicKeyOf, readSigningKey } from '../fleet/signature.ts';
import { asJson, type Json } from '../json.ts';
import type { ConnectPlace } from './place.ts';
import { ConnectRefusal } from './refusal.ts';

export const FLEET_KEY_ID = 'connected';
/**
 * An agent and a broker rewrite their own configuration when a new edition arrives, which is what a
 * step before may have caused. That takes milliseconds; an operator who holds the file is answered `busy`.
 */
const LOCK_WAIT_MS = 5_000;

/** A change of one configuration under its lock. A machine that was never set up has no folder for it yet. */
export function changing<T>(file: string, run: () => Promise<T> | T): Promise<T> {
  ensureStateDir(file);
  return withConfigLock(file, run, LOCK_WAIT_MS);
}

/** The public key of a trust this operation wrote; null for any other. */
function ownKeyOf(trust: FleetTrust | undefined): string | null {
  const [only, ...more] = trust ?? [];
  return only?.id === FLEET_KEY_ID && more.length === 0 ? only.publicKey : null;
}

/** The private key of the fleet, on the machine that made it. */
function fleetKey({ files }: ConnectPlace): string | null {
  return existsSync(files.fleetKey) ? readSigningKey(files.fleetKey) : null;
}

/** The private key of the fleet, made now if this machine starts one. */
export function ensureFleetKey(place: ConnectPlace): string {
  const kept = fleetKey(place);
  if (kept !== null) return kept;
  const { privateKeyPem } = generateSigningKey();
  ensureStateDir(place.files.fleetKey);
  writeFileAtomicSync(place.files.fleetKey, privateKeyPem, {
    mode: 0o600,
    replace: false,
  });
  return privateKeyPem;
}

export const trustIn = (privateKeyPem: string): FleetTrust => [
  { id: FLEET_KEY_ID, publicKey: publicKeyOf(privateKeyPem) },
];

/** A file as it is, without defaults written into it; null when there is none. */
export function rawJson(path: string): Json | null {
  const reading = readJsonOnce(path, anyJson, { limit: MAX_CONFIG_FILE_BYTES });
  if (reading.state === 'missing') return null;
  if (reading.state !== 'read') throw new Error(`${path}: ${reading.detail}`);
  return asJson(reading.value);
}

/** Written only when it says something else, so a repeated step restarts nobody. */
export function writeJson(path: string, value: unknown): void {
  if (JSON.stringify(rawJson(path)) === JSON.stringify(value)) return;
  ensureStateDir(path);
  writePrivateText(path, `${JSON.stringify(value, null, 2)}\n`);
}

/** The edition under this path; null when there is none. */
export function keptEdition(path: string, trust: FleetTrust): OpenedBundle | null {
  const value = rawJson(path);
  if (value === null) return null;
  const opening = openBundle(value, trust, { requireFull: false });
  if (!opening.ok)
    throw new ConnectRefusal(
      'foreign-fleet',
      `It keeps the settings of another fleet in ${path}.`,
    );
  return opening.opened;
}

/** Whether a copy without a configuration beside it was left by an interrupted step of ours. */
function isOwnRemnant(path: string): boolean {
  const value = rawJson(path);
  if (value === null) return true;
  const { data } = FleetBundleSchema.safeParse(value);
  const parts = data === undefined ? [] : [data.full, ...Object.values(data.slices)];
  return (
    parts.length > 0 &&
    parts.every((part) => (part?.keyId ?? FLEET_KEY_ID) === FLEET_KEY_ID)
  );
}

const foreign = (reason: string): ConnectStanding => ({ state: 'foreign', reason });

export function standingOf(place: ConnectPlace): ConnectStanding {
  const { files } = place;
  const [hasNode, hasBroker] = [
    existsSync(files.nodeConfig),
    existsSync(files.brokerConfig),
  ];
  if (!hasNode) {
    if (hasBroker) return foreign('It runs a broker that was set up by hand.');
    if (![files.nodeCopy, files.brokerCopy].every(isOwnRemnant))
      return foreign(`It keeps the settings of another fleet in ${files.nodeCopy}.`);
    const key = fleetKey(place);
    if (key === null) return { state: 'free' };
    const publicKey = publicKeyOf(key);
    return { state: 'member', name: null, publicKey, keepsKey: true, broker: null };
  }
  const node = loadNodeConfig(files.nodeConfig);
  const publicKey = ownKeyOf(node.fleet?.trust);
  const [lane, ...more] = node.brokers;
  if (publicKey === null || lane?.certificate === undefined || more.length > 0)
    return foreign(
      `It is already connected as ${node.nodeId}, in a fleet set up in another way.`,
    );
  if (hasBroker) {
    const broker = loadBrokerConfig(files.brokerConfig);
    if (ownKeyOf(broker.fleet?.trust) !== publicKey || broker.tls === undefined)
      return foreign('It runs a broker of another fleet.');
  }
  const key = fleetKey(place);
  return {
    state: 'member',
    name: node.nodeId,
    publicKey,
    keepsKey: key !== null && publicKeyOf(key) === publicKey,
    broker: lane.id,
  };
}

/** Refuses a machine of anybody else, or of this fleet under another name. Nothing is written before. */
export function assertOurs(place: ConnectPlace, name: string, trust: FleetTrust): void {
  const standing = standingOf(place);
  if (standing.state === 'foreign')
    throw new ConnectRefusal('foreign-fleet', standing.reason);
  if (standing.state === 'free') return;
  if (standing.publicKey !== ownKeyOf(trust))
    throw new ConnectRefusal(
      'foreign-fleet',
      'It is connected to other machines already, in another fleet.',
    );
  if (standing.name !== null && standing.name !== name)
    throw new ConnectRefusal(
      'name-taken',
      `It is in this fleet already, under the name ${standing.name}.`,
    );
}

/** A delivered edition, verified with the key that came with it. */
export function openedFor(
  name: string,
  { trust, bundle }: { trust: FleetTrust; bundle: FleetBundle },
): OpenedBundle {
  const opening = openBundle(bundle, trust, { requireFull: true });
  if (ownKeyOf(trust) === null || !opening.ok)
    throw new ConnectRefusal(
      'invalid-request',
      'The settings of the fleet are not signed by it.',
    );
  if (opening.opened.manifest?.members[name] === undefined)
    throw new ConnectRefusal('invalid-request', `The fleet has no machine ${name}.`);
  return opening.opened;
}
