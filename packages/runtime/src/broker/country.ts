import { existsSync } from 'node:fs';
import { isIP } from 'node:net';
import {
  lookupServerCountry,
  SERVER_COUNTRY_EMBEDDED_FILE,
  serverCountryDatabasePath,
} from 'stitchkit/geo';
import { embeddedFile } from 'stitchkit/service-host';
import { wireLogger } from '../logger.ts';

let loggedLookupError = false;

/**
 * Resolves an optional sidecar `server-country.mmdb.gz` placed beside a standalone JS bundle
 * (`<entry>.server-country.mmdb.gz`) when neither an embedded binary asset nor a `packageFileCandidates`
 * location (`../geo-data/` or `node_modules/stitchkit/geo-data/`) is present.
 */
function sidecarDatabasePath(): string | undefined {
  if (embeddedFile(SERVER_COUNTRY_EMBEDDED_FILE) !== undefined) return undefined;
  if (serverCountryDatabasePath() !== undefined) return undefined;
  const entry = process.argv[1];
  if (entry === undefined || entry === '') return undefined;
  const candidate = `${entry}.server-country.mmdb.gz`;
  return existsSync(candidate) ? candidate : undefined;
}

/**
 * Offline ISO 3166-1 alpha-2 country lookup for an already-attributed peer IP address.
 *
 * Runs ONLY inside the broker at node admission: never touches the network, never performs DNS
 * resolution (non-IP literals return `null` immediately), and lazily loads the bundled MMDB only
 * when a public IP is observed so private/loopback-only deployments and agents pay zero RSS.
 */
export async function lookupPeerCountry(address: string | null): Promise<string | null> {
  if (address === null || isIP(address) === 0) return null;
  const databasePath = sidecarDatabasePath();
  return lookupServerCountry(address, {
    ...(databasePath === undefined ? {} : { databasePath }),
    onError: (error) => {
      if (loggedLookupError) return;
      loggedLookupError = true;
      wireLogger.error('[wire] offline country lookup unavailable', {
        error: error instanceof Error ? error.message : String(error),
      });
    },
  });
}
