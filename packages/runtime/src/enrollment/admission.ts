import { accessSync, constants } from 'node:fs';
import { parseJsonBytes, readRegularFileSync } from 'stitchkit/files';
import type { EnrollmentAdmissionRequest } from '../../../contracts/src/enrollment/request.ts';
import { sameAddresses } from '../../../contracts/src/fleet/store.ts';
import type { Sha256 } from '../../../contracts/src/protocol/paths.ts';
import { type BrokerConfig, BrokerConfigSchema } from '../config/broker.ts';
import { loadBrokerConfig, MAX_CONFIG_FILE_BYTES } from '../config/io.ts';
import { withConfigLock } from '../config/transaction.ts';
import { applyBrokerTables } from '../fleet/projection.ts';
import { asJson } from '../json.ts';
import { EnrollmentError } from './failure.ts';
import { writePrivate } from './files.ts';
import type { RequestJournal } from './journal.ts';
import { materialFor, verifiedCopy } from './material.ts';
import { brokerObservation } from './observe.ts';
import type { Outcome, Steps } from './steps.ts';
import { OWN_EFFECTS, settled } from './wait.ts';

function localBrokerUrl(config: BrokerConfig): string {
  const host = ['0.0.0.0', '::', '127.0.0.1'].includes(config.host)
    ? '127.0.0.1'
    : config.host;
  return `http://${host.includes(':') ? `[${host}]` : host}:${config.port}`;
}

/** What the broker's own files and its running process say about this node, without a write. */
async function observe(request: EnrollmentAdmissionRequest) {
  // Preserve native access denial before the human-readable config loader formats its error.
  accessSync(request.config, constants.R_OK);
  const config = loadBrokerConfig(request.config);
  if (config.fleet === undefined) throw new EnrollmentError('admission-denied');
  const opened = verifiedCopy(config.fleet.copy, config.fleet.trust, true);
  const material = materialFor(opened, config.fleet.trust, request.nodeId);
  const health = await brokerObservation(
    localBrokerUrl(config),
    request.expectedVersion,
    opened.serial,
  );
  // Revocation wins over the roster: a revoked digest is never admitted even while still listed on
  // the node's row, and enrollment refuses both revoked digests and any second digest for a listed node.
  const revoked = new Set(config.revokedTokenSha256s);
  const listedRow = config.nodes.find((node) => node.id === request.nodeId);
  const listed = listedRow?.tokenSha256s ?? [];
  const admitted = listed.filter((digest) => !revoked.has(digest));
  const addressesMatch =
    request.addresses === undefined ||
    sameAddresses(listedRow?.addresses, request.addresses);
  if (
    request.tokenSha256 !== undefined &&
    (revoked.has(request.tokenSha256) ||
      (listed.length > 0 && !listed.includes(request.tokenSha256)))
  )
    throw new EnrollmentError('credential-conflict');
  const running = health.fleet.machines.some((node) => node.nodeId === request.nodeId);
  return { config, opened, material, listed, admitted, addressesMatch, running };
}

/** File publication is not runtime admission: the running broker must report this row too. */
async function admittedByRuntime(request: EnrollmentAdmissionRequest) {
  const observed = await observe(request);
  if (observed.admitted.length === 0 || !observed.addressesMatch || !observed.running)
    throw new EnrollmentError('runtime-unavailable');
  return observed;
}

function admit(
  request: EnrollmentAdmissionRequest,
  digest: Sha256,
  observed: Awaited<ReturnType<typeof observe>>,
): void {
  accessSync(request.config, constants.R_OK | constants.W_OK);
  const { config, opened } = observed;
  // Defense-in-depth before any write: refuse a revoked digest or a conflicting digest for an
  // already-listed node row even if this helper is called outside the preflight guard.
  const revoked = new Set(config.revokedTokenSha256s);
  if (
    revoked.has(digest) ||
    (observed.listed.length > 0 && !observed.listed.includes(digest))
  )
    throw new EnrollmentError('credential-conflict');
  if (opened.manifest === null) throw new EnrollmentError('bundle-invalid');
  // Project over the raw JSON rather than writing Zod-materialised defaults (such as
  // `maxRetainedBytes: 0` on topic namespaces), so FleetKeeper sees `aligned` immediately instead
  // of rewriting broker.json and triggering a spurious supervisor reload 5 seconds later.
  const currentBytes = readRegularFileSync(request.config, {
    limit: MAX_CONFIG_FILE_BYTES,
  });
  const rawConfig = asJson(parseJsonBytes(currentBytes));
  // Gate row insertion on `listed`, never on `admitted`: a node whose listed digest(s) are all
  // revoked already owns a roster row and must never gain a duplicate `nodeId` entry.
  const rawNodes = Array.isArray(rawConfig.nodes) ? rawConfig.nodes : config.nodes;
  const requestedAddresses = request.addresses;
  const raw =
    observed.listed.length === 0
      ? {
          ...rawConfig,
          nodes: [
            ...rawNodes,
            {
              id: request.nodeId,
              tokenSha256s: [digest],
              note: '',
              ...(requestedAddresses === undefined
                ? {}
                : { addresses: [...requestedAddresses] }),
            },
          ],
        }
      : requestedAddresses !== undefined && !observed.addressesMatch
        ? {
            ...rawConfig,
            nodes: rawNodes.map((entry) => {
              const row = asJson(entry);
              return row.id === request.nodeId
                ? { ...row, addresses: [...requestedAddresses] }
                : row;
            }),
          }
        : rawConfig;
  const projected = applyBrokerTables(raw, opened.manifest);
  BrokerConfigSchema.parse(projected);
  const body = `${JSON.stringify(projected, null, 2)}\n`;
  if (!Buffer.from(currentBytes).equals(Buffer.from(body)))
    writePrivate(request.config, projected);
  const reloaded = loadBrokerConfig(request.config);
  const confirmed = reloaded.nodes.find((node) => node.id === request.nodeId);
  if (
    !confirmed?.tokenSha256s.includes(digest) ||
    reloaded.revokedTokenSha256s.includes(digest) ||
    (request.addresses !== undefined &&
      !sameAddresses(confirmed.addresses, request.addresses))
  )
    throw new EnrollmentError('credential-conflict');
}

/**
 * The broker side: its operating-system owner admits one node's credential digest into the roster
 * the broker already keeps. `plan` hands out the node's bootstrap material and never claims
 * admission; `status` answers `admitted` only once the running broker reports the node.
 */
export const admissionFlow = {
  async inspect(
    request: EnrollmentAdmissionRequest,
    operation: 'plan' | 'status',
    steps: Steps,
  ): Promise<Outcome> {
    const observed = await steps.run('preflight', () => observe(request));
    const { material, admitted, addressesMatch } = observed;
    if (operation === 'plan' || admitted.length === 0 || !addressesMatch)
      return { kind: 'admission', status: 'planned', material, admitted };
    const confirmed = await steps.run('admission', () => admittedByRuntime(request));
    return {
      kind: 'admission',
      status: 'admitted',
      material: confirmed.material,
      admitted: confirmed.admitted,
    };
  },

  async mutation(request: EnrollmentAdmissionRequest, digest: Sha256, steps: Steps) {
    await steps.run('preflight', () => settled(() => observe(request), OWN_EFFECTS));
    return async (journal: RequestJournal): Promise<Outcome> => {
      journal.save();
      await steps.run('configuration', () =>
        withConfigLock(request.config, async () => {
          const observed = await steps.run('preflight', () => observe(request));
          await steps.record('admission', () => admit(request, digest, observed));
        }),
      );
      const observed = await steps.run('admission', () =>
        settled(() => admittedByRuntime(request), OWN_EFFECTS),
      );
      return {
        kind: 'admission',
        status: 'admitted',
        material: observed.material,
        admitted: observed.admitted,
      };
    };
  },
};
