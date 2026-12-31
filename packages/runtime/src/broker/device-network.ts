import { execFileSync } from 'node:child_process';
import { createPublicKey, verify } from 'node:crypto';
import { networkInterfaces } from 'node:os';
import { devicePairingSigningPayload } from '../../../contracts/src/device/contracts.ts';
import type { NodeId } from '../../../contracts/src/protocol/identity.ts';
import type { BrokerConfig } from '../config/broker.ts';
import { sha256 } from '../config/io.ts';
import { isLoopbackHost } from './handshake.ts';

/** Derives a device's immutable wire id (`device-<20 hex>`) from its raw 32-byte Ed25519 public key. */
export function deviceIdFromPublicKey(publicKeyBase64Url: string): NodeId | null {
  const raw = Buffer.from(publicKeyBase64Url, 'base64url');
  if (raw.length !== 32) return null;
  return `device-${sha256(raw).slice(0, 20)}`;
}

/** Verifies the Ed25519 pairing proof binding `device` and one-time `code` to `publicKeyBase64Url`. */
export function verifyDevicePairingSignature(
  publicKeyBase64Url: string,
  code: string,
  device: NodeId,
  signatureBase64Url: string,
): boolean {
  try {
    const publicKey = createPublicKey({
      key: { kty: 'OKP', crv: 'Ed25519', x: publicKeyBase64Url },
      format: 'jwk',
    });
    const payload = Buffer.from(devicePairingSigningPayload(code, device), 'utf8');
    const signature = Buffer.from(signatureBase64Url, 'base64url');
    if (signature.length !== 64) return false;
    return verify(null, payload, publicKey, signature);
  } catch {
    return false;
  }
}

/**
 * The name a Mac answers to on its own network. It stays when the router gives the machine another
 * address, so a phone that was paired at home finds it again. Null elsewhere: Linux answers to such a
 * name only with a service of its own.
 */
function bonjourName(): string | null {
  if (process.platform !== 'darwin') return null;
  try {
    // `hostname()` is what the router called the machine; this is what the machine calls itself. The
    // program reads one local setting, and a second only bounds a hang.
    const name = execFileSync('/usr/sbin/scutil', ['--get', 'LocalHostName'], {
      encoding: 'utf8',
      timeout: 1_000,
      stdio: ['ignore', 'pipe', 'ignore'],
    }).trim();
    return /^[A-Za-z0-9-]{1,63}$/.test(name) ? `${name}.local` : null;
  } catch {
    return null;
  }
}

/**
 * Where another machine finds a broker that listens like this; empty when none can. Asked for each
 * invitation, because the addresses of a machine change while its broker runs.
 */
export function listenedAddresses(
  { host, port, tls }: Pick<BrokerConfig, 'host' | 'port' | 'tls'>,
  localName: () => string | null = bonjourName,
): string[] {
  if (isLoopbackHost(host)) return [];
  const everywhere = host === '0.0.0.0' || host === '::';
  const addresses = everywhere
    ? Object.values(networkInterfaces())
        .flatMap((entries) => entries ?? [])
        // A link-local address means nothing without the interface it belongs to.
        .filter(
          ({ internal, address, family }) =>
            !internal &&
            !/^(fe80:|169\.254\.)/i.test(address) &&
            (family === 'IPv4' || host === '::'),
        )
        .sort((left, right) => left.family.localeCompare(right.family))
        .map(({ address }) => address)
    : [host];
  const scheme = tls === undefined ? 'http' : 'https';
  const name = everywhere && addresses.length > 0 ? localName() : null;
  return [...new Set(name === null ? addresses : [name, ...addresses])]
    .slice(0, 32)
    .map((address) =>
      address.includes(':')
        ? `${scheme}://[${address}]:${port}`
        : `${scheme}://${address}:${port}`,
    );
}
