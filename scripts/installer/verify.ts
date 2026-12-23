import { createHash, createPublicKey, type KeyObject, verify } from 'node:crypto';
import { accessSync, constants as fsConstants, readFileSync, statSync } from 'node:fs';
import {
  InstallerAbortError,
  InstallerError,
  type InstallerLogger,
  ReleaseSetError,
  SEMVER_PATTERN,
} from './cli.ts';
import type { ReleaseSource } from './source.ts';

const EMBEDDED_KEY_PATTERN = /^[A-Za-z0-9_-]{43}$/;
const SPKI_PEM_PATTERN =
  /^-----BEGIN PUBLIC KEY-----\r?\n[A-Za-z0-9+/=\r\n]+\r?\n-----END PUBLIC KEY-----$/;
const SIGNATURE_BYTES = 64;
/** The edition of `manifest.json` this installer reads; another one is refused, never guessed. */
const MANIFEST_SCHEMA = 'stitch-release/1';
const SUMS_LINE_PATTERN = /^([a-f0-9]{64})[ \t]+(\S+)$/;

export function sha256Hex(data: Uint8Array): string {
  return createHash('sha256').update(data).digest('hex');
}

export function validateEmbeddedPublicKey(raw: string | undefined): string {
  if (raw === undefined || !EMBEDDED_KEY_PATTERN.test(raw)) {
    throw new InstallerError('missing or invalid embedded release public key');
  }
  return raw;
}

/**
 * Checks `--pubkey` file presence, readability, and SPKI Ed25519 PEM validity before any download.
 * Requiring a pure `PUBLIC KEY` PEM block rejects private-key PEM files and malformed inputs.
 */
export function loadExternalPublicKey(pubkeyFile: string): KeyObject {
  let isFile = false;
  try {
    isFile = statSync(pubkeyFile).isFile();
  } catch {
    isFile = false;
  }
  if (!isFile) {
    throw new InstallerError(`public key file not found: ${pubkeyFile}`);
  }
  try {
    accessSync(pubkeyFile, fsConstants.R_OK);
  } catch (cause) {
    throw new InstallerError(`public key file is not readable: ${pubkeyFile}`, { cause });
  }
  let pem: string;
  try {
    pem = readFileSync(pubkeyFile, 'utf8');
  } catch (cause) {
    throw new InstallerError(`public key file is not readable: ${pubkeyFile}`, { cause });
  }
  return parseSpkiEd25519Pem(pem);
}

function parseSpkiEd25519Pem(pem: string): KeyObject {
  const trimmed = pem.trim();
  if (!SPKI_PEM_PATTERN.test(trimmed)) {
    throw new InstallerError('invalid release checksum signature');
  }
  let key: KeyObject;
  try {
    key = createPublicKey({ key: trimmed, format: 'pem', type: 'spki' });
  } catch (cause) {
    throw new InstallerError('invalid release checksum signature', { cause });
  }
  if (key.asymmetricKeyType !== 'ed25519') {
    throw new InstallerError('invalid release checksum signature');
  }
  return key;
}

export function parseEmbeddedEd25519Key(jwkX: string): KeyObject {
  const validated = validateEmbeddedPublicKey(jwkX);
  let key: KeyObject;
  try {
    key = createPublicKey({
      format: 'jwk',
      key: { kty: 'OKP', crv: 'Ed25519', x: validated },
    });
  } catch (cause) {
    throw new InstallerError('invalid release checksum signature', { cause });
  }
  if (key.asymmetricKeyType !== 'ed25519') {
    throw new InstallerError('invalid release checksum signature');
  }
  return key;
}

/**
 * `SHA256SUMS.sig` is one raw 64-byte signature, or two in a row while the signing key is replaced.
 * The file names no key and the order means nothing: the pinned key has to verify one of them.
 */
export function verifySumsSignature(
  sumsBytes: Uint8Array,
  sigBytes: Uint8Array,
  publicKey: KeyObject,
): void {
  const { byteLength } = sigBytes;
  const signatures =
    byteLength === SIGNATURE_BYTES
      ? [sigBytes]
      : byteLength === 2 * SIGNATURE_BYTES
        ? [sigBytes.subarray(0, SIGNATURE_BYTES), sigBytes.subarray(SIGNATURE_BYTES)]
        : [];
  if (
    publicKey.asymmetricKeyType !== 'ed25519' ||
    !signatures.some((signature) => verify(null, sumsBytes, publicKey, signature))
  ) {
    throw new ReleaseSetError('invalid release checksum signature');
  }
}

export function parseSha256Sums(sumsBytes: Uint8Array): Map<string, string> {
  let text: string;
  try {
    text = new TextDecoder('utf-8', { fatal: true }).decode(sumsBytes);
  } catch (cause) {
    throw new ReleaseSetError('SHA256SUMS is not valid UTF-8', { cause });
  }
  const map = new Map<string, string>();
  for (const line of text.split(/\r?\n/)) {
    if (line === '') continue;
    const match = SUMS_LINE_PATTERN.exec(line);
    if (!match) {
      throw new ReleaseSetError('SHA256SUMS contains a malformed line');
    }
    const digest = match[1];
    const filename = match[2];
    if (digest === undefined || filename === undefined) {
      throw new ReleaseSetError('SHA256SUMS contains a malformed line');
    }
    if (map.has(filename)) {
      throw new ReleaseSetError(`SHA256SUMS contains duplicate entry for ${filename}`);
    }
    map.set(filename, digest);
  }
  return map;
}

export type VerifiedManifest = {
  version: string;
  candidateFile: string;
  /** The lowest Bun this release runs on; null when it names none. */
  minBunVersion: string | null;
};

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function verifyAndParseManifest(
  manifestBytes: Uint8Array,
  sums: ReadonlyMap<string, string>,
  pinnedVersion: string | null,
): VerifiedManifest {
  const wantManifest = sums.get('manifest.json');
  if (wantManifest === undefined) {
    throw new ReleaseSetError('SHA256SUMS does not list manifest.json');
  }
  const gotManifest = sha256Hex(manifestBytes);
  if (gotManifest !== wantManifest) {
    throw new ReleaseSetError(
      `manifest.json checksum mismatch (expected ${wantManifest}, got ${gotManifest})`,
    );
  }

  let text: string;
  try {
    text = new TextDecoder('utf-8', { fatal: true }).decode(manifestBytes);
  } catch (cause) {
    throw new ReleaseSetError('manifest.json is not valid UTF-8', { cause });
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch (cause) {
    throw new ReleaseSetError('manifest.json is not valid JSON', { cause });
  }

  if (!isPlainObject(parsed) || parsed.schema !== MANIFEST_SCHEMA) {
    throw new ReleaseSetError(
      `manifest.json is not ${MANIFEST_SCHEMA}: an older release installs with the install.sh published beside it`,
    );
  }
  if (parsed.tool !== 'stitchwire') {
    throw new ReleaseSetError('manifest.json is not of a stitchwire release');
  }
  const { version, assets, requires } = parsed;
  if (typeof version !== 'string' || !SEMVER_PATTERN.test(version)) {
    throw new ReleaseSetError(
      'manifest.json does not declare a version of the form X.Y.Z',
    );
  }
  // A signature also fits another release of this product; the version is what binds the set to the ask.
  if (pinnedVersion !== null && version !== pinnedVersion) {
    throw new ReleaseSetError(
      `the release names version ${version}, not the requested ${pinnedVersion}`,
    );
  }

  const candidateFile = `stitchwire-${version}`;
  if (
    !Array.isArray(assets) ||
    !assets.some(
      (asset) =>
        isPlainObject(asset) &&
        asset.kind === 'candidate' &&
        asset.name === candidateFile,
    )
  ) {
    throw new ReleaseSetError(`manifest.json does not list the runtime ${candidateFile}`);
  }
  if (!Array.isArray(requires))
    throw new ReleaseSetError('manifest.json does not state what it requires');
  let minBunVersion: string | null = null;
  for (const entry of requires) {
    if (
      !isPlainObject(entry) ||
      typeof entry.version !== 'string' ||
      !SEMVER_PATTERN.test(entry.version)
    )
      throw new ReleaseSetError('manifest.json has a malformed requirement');
    if (entry.tool !== 'bun')
      throw new ReleaseSetError(
        `manifest.json requires ${String(entry.tool)}, unknown to this installer`,
      );
    minBunVersion = entry.version;
  }

  return { version, candidateFile, minBunVersion };
}

export async function fetchAndVerifyRelease(params: {
  source: ReleaseSource;
  pinnedVersion: string | null;
  verificationKey: KeyObject;
  logger: InstallerLogger;
}): Promise<VerifiedManifest & { sums: Map<string, string> }> {
  const { source, pinnedVersion, verificationKey, logger } = params;
  logger.say(`fetching release manifest from ${source.origin}…`);
  const manifestBytes = await source.readMetadata('manifest.json');
  const sumsBytes = await source.readMetadata('SHA256SUMS');

  let sigBytes: Uint8Array;
  try {
    sigBytes = await source.readMetadata('SHA256SUMS.sig');
  } catch (err) {
    if (err instanceof InstallerAbortError) throw err;
    throw new ReleaseSetError('cannot fetch release checksum signature', { cause: err });
  }
  verifySumsSignature(sumsBytes, sigBytes, verificationKey);

  const sums = parseSha256Sums(sumsBytes);
  const manifest = verifyAndParseManifest(manifestBytes, sums, pinnedVersion);
  await source.verifyListed(sums);
  return { ...manifest, sums };
}
