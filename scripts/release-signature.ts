import { createPublicKey, sign, verify } from 'node:crypto';
import { readFileSync } from 'node:fs';

export const SIGNATURE_FILE = 'SHA256SUMS.sig';

/** Raw Ed25519 signatures, 64 bytes each: one, or two in a row while the signing key is replaced. */
const SIGNATURE_BYTES = 64;
export const MAX_SIGNATURE_FILE_BYTES = 2 * SIGNATURE_BYTES;

/**
 * The key of the standalone installer as it ships. The release tools verify with it, not with the
 * product description it is built from, so a stale installer cannot be published.
 */
export function releasePublicKey(): string {
  const bootstrap = readFileSync(
    new URL('../contrib/install.sh', import.meta.url),
    'utf8',
  );
  const key = /^RELEASE_PUBLIC_KEY='([A-Za-z0-9_-]{43})'$/m.exec(bootstrap)?.[1];
  if (!key) throw new Error('standalone installer lacks the release verification key');
  return key;
}

export function signChecksums(checksums: Uint8Array, key: string): Buffer {
  return sign(null, checksums, key);
}

export function assertSignedChecksums(
  checksums: Uint8Array,
  signature: Uint8Array,
  key = releasePublicKey(),
): void {
  const publicKey = createPublicKey({
    key: { kty: 'OKP', crv: 'Ed25519', x: key },
    format: 'jwk',
  });
  const { byteLength } = signature;
  const whole = byteLength === SIGNATURE_BYTES || byteLength === MAX_SIGNATURE_FILE_BYTES;
  const offsets = whole
    ? [0, SIGNATURE_BYTES].filter((offset) => offset < byteLength)
    : [];
  if (
    !offsets.some((at) =>
      verify(null, checksums, publicKey, signature.subarray(at, at + SIGNATURE_BYTES)),
    )
  )
    throw new Error('release checksum signature does not match the installer trust root');
}
