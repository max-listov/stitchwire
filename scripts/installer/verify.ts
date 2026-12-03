import { createHash, createPublicKey, type KeyObject, verify } from 'node:crypto';
import { accessSync, constants as fsConstants, readFileSync, statSync } from 'node:fs';
import { InstallerAbortError, InstallerError, type InstallerLogger } from './cli.ts';
import { fetchBytes, type TransportOptions } from './transport.ts';

const EMBEDDED_KEY_PATTERN = /^[A-Za-z0-9_-]{43}$/;
const SPKI_PEM_PATTERN = /^-----BEGIN PUBLIC KEY-----\r?\n[A-Za-z0-9+/=\r\n]+\r?\n-----END PUBLIC KEY-----$/;
const SUMS_LINE_PATTERN = /^([a-f0-9]{64})[ \t]+(\S+)$/;
const SEMVER_PATTERN = /^[0-9]+\.[0-9]+\.[0-9]+$/;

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

export function parseSpkiEd25519Pem(pem: string): KeyObject {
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

export function verifySumsSignature(sumsBytes: Uint8Array, sigBytes: Uint8Array, publicKey: KeyObject): void {
  if (
    publicKey.asymmetricKeyType !== 'ed25519' ||
    sigBytes.byteLength !== 64 ||
    !verify(null, sumsBytes, publicKey, sigBytes)
  ) {
    throw new InstallerError('invalid release checksum signature');
  }
}

export function parseSha256Sums(sumsBytes: Uint8Array): Map<string, string> {
  let text: string;
  try {
    text = new TextDecoder('utf-8', { fatal: true }).decode(sumsBytes);
  } catch (cause) {
    throw new InstallerError('SHA256SUMS is not valid UTF-8', { cause });
  }
  const map = new Map<string, string>();
  for (const line of text.split(/\r?\n/)) {
    if (line === '') continue;
    const match = SUMS_LINE_PATTERN.exec(line);
    if (!match) {
      throw new InstallerError('SHA256SUMS contains a malformed line');
    }
    const digest = match[1];
    const filename = match[2];
    if (digest === undefined || filename === undefined) {
      throw new InstallerError('SHA256SUMS contains a malformed line');
    }
    if (map.has(filename)) {
      throw new InstallerError(`SHA256SUMS contains duplicate entry for ${filename}`);
    }
    map.set(filename, digest);
  }
  return map;
}

export type VerifiedManifest = {
  version: string;
  candidateFile: string;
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
    throw new InstallerError('SHA256SUMS does not list manifest.json');
  }
  const gotManifest = sha256Hex(manifestBytes);
  if (gotManifest !== wantManifest) {
    throw new InstallerError(
      `manifest.json checksum mismatch (expected ${wantManifest}, got ${gotManifest})`,
    );
  }

  let text: string;
  try {
    text = new TextDecoder('utf-8', { fatal: true }).decode(manifestBytes);
  } catch (cause) {
    throw new InstallerError('manifest.json is not valid UTF-8', { cause });
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch (cause) {
    throw new InstallerError('manifest.json is not valid JSON', { cause });
  }

  if (!isPlainObject(parsed) || !isPlainObject(parsed.candidate)) {
    throw new InstallerError('manifest.json does not declare a candidate.version of the form X.Y.Z');
  }

  const version = parsed.candidate.version;
  if (typeof version !== 'string' || !SEMVER_PATTERN.test(version)) {
    throw new InstallerError('manifest.json does not declare a candidate.version of the form X.Y.Z');
  }

  if (pinnedVersion !== null) {
    const requested = pinnedVersion.replace(/^v/, '');
    if (version !== requested) {
      throw new InstallerError(`the release names version ${version}, not the requested ${requested}`);
    }
  }

  const candidateFile = `stitchwire-${version}`;
  if (parsed.candidate.file !== candidateFile) {
    throw new InstallerError(`manifest.json candidate.file is not ${candidateFile}`);
  }

  return { version, candidateFile };
}

export async function fetchAndVerifyRelease(params: {
  baseUrl: string;
  pinnedVersion: string | null;
  verificationKey: KeyObject;
  transport: TransportOptions;
  logger: InstallerLogger;
}): Promise<{ version: string; candidateFile: string; sums: Map<string, string> }> {
  const { baseUrl, pinnedVersion, verificationKey, transport, logger } = params;
  logger.say(`fetching release manifest from ${baseUrl}…`);
  const manifestBytes = await fetchBytes(`${baseUrl}/manifest.json`, transport);
  const sumsBytes = await fetchBytes(`${baseUrl}/SHA256SUMS`, transport);

  let sigBytes: Uint8Array;
  try {
    sigBytes = await fetchBytes(`${baseUrl}/SHA256SUMS.sig`, transport);
  } catch (err) {
    if (err instanceof InstallerAbortError || transport.signal?.aborted) throw err;
    throw new InstallerError('cannot fetch release checksum signature', { cause: err });
  }
  verifySumsSignature(sumsBytes, sigBytes, verificationKey);

  const sums = parseSha256Sums(sumsBytes);
  const { version, candidateFile } = verifyAndParseManifest(manifestBytes, sums, pinnedVersion);
  return { version, candidateFile, sums };
}
