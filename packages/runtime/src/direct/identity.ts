import { createHash, X509Certificate } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { writeFileAtomicSync } from 'stitchkit/files/atomic';
import { secretsEqual } from 'stitchkit/server';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import { createOwnCertificate } from '../broker/own-certificate.ts';

export interface DirectIdentity {
  readonly cert: string;
  readonly key: string;
  readonly certSha256: string;
}

/** Lowercase hex SHA-256 of a raw DER-encoded X.509 certificate, or null when absent/empty. */
export function sha256Der(raw: Uint8Array | Buffer | undefined | null): string | null {
  if (raw === undefined || raw === null || raw.byteLength === 0) return null;
  return createHash('sha256').update(raw).digest('hex');
}

/** Extracts the lowercase hex SHA-256 DER digest from a PEM-encoded X.509 certificate. */
function certPemSha256(certPem: string): string {
  const digest = sha256Der(new X509Certificate(certPem).raw);
  if (digest === null) throw new Error('certificate has empty DER encoding');
  return digest;
}

/**
 * Loads the node's permanent mTLS certificate and private key, or generates them once via
 * `createOwnCertificate()` with `0600` permissions from birth.
 */
export function loadOrCreateDirectIdentity(
  certPath: string,
  keyPath: string,
): DirectIdentity {
  if (existsSync(certPath) && existsSync(keyPath)) {
    const cert = readFileSync(certPath, 'utf8');
    const key = readFileSync(keyPath, 'utf8');
    return { cert, key, certSha256: certPemSha256(cert) };
  }
  mkdirSync(dirname(certPath), { recursive: true, mode: 0o700 });
  mkdirSync(dirname(keyPath), { recursive: true, mode: 0o700 });
  const created = createOwnCertificate();
  writeFileAtomicSync(keyPath, created.key, { mode: 0o600, replace: false });
  writeFileAtomicSync(certPath, created.certificate, { mode: 0o600, replace: false });
  const cert = readFileSync(certPath, 'utf8');
  const key = readFileSync(keyPath, 'utf8');
  return { cert, key, certSha256: certPemSha256(cert) };
}

/**
 * Resolves a peer's `NodeId` from its mTLS DER SHA-256 digest using constant-time comparison
 * across the live pinned peer table. Returns `null` when unknown.
 */
export function matchPeerByCertSha256(
  peers: ReadonlyMap<NodeId, string>,
  actualSha256: string,
): NodeId | null {
  let matched: NodeId | null = null;
  for (const [nodeId, expected] of peers) {
    if (secretsEqual(actualSha256, expected)) matched = nodeId;
  }
  return matched;
}
