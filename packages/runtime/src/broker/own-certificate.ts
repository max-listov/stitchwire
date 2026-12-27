import { createPublicKey, generateKeyPairSync, randomBytes, sign } from 'node:crypto';

/**
 * The certificate of a broker without a public name, made here and signed with its own key. Nothing on
 * the machine has to help: a small server need not have `openssl`, and Bun makes no certificates.
 *
 * It is one fixed X.509 v3 form, written in DER: P-256, which every TLS client takes, and no
 * authority over other certificates. Its nodes compare the certificate itself, so it names nobody.
 */

/** One DER value: the tag, the length and what is inside. */
function der(tag: number, ...parts: readonly Uint8Array[]): Uint8Array {
  const body = Buffer.concat(parts);
  const length: number[] = [];
  for (let rest = body.length; rest > 0; rest >>>= 8) length.unshift(rest & 0xff);
  const head = body.length < 0x80 ? [body.length] : [0x80 | length.length, ...length];
  return Buffer.concat([Uint8Array.of(tag, ...head), body]);
}
const sequence = (...parts: Uint8Array[]) => der(0x30, ...parts);
const text = (value: string) => Buffer.from(value, 'latin1');
const oid = (hex: string) => der(0x06, Buffer.from(hex, 'hex'));
/** A bit string of whole bytes: none of its last bits is unused. */
const bits = (value: Uint8Array) => der(0x03, Uint8Array.of(0), value);

const ECDSA_WITH_SHA256 = sequence(oid('2a8648ce3d040302'));
const NAME = sequence(
  der(0x31, sequence(oid('550403'), der(0x0c, text('StitchWire broker')))),
);
/**
 * Always valid, with the date RFC 5280 gives a certificate without an end. A date would protect nothing,
 * because the nodes trust this one certificate until their configuration names another; it would only
 * cut them all off on one day, or a machine with a wrong clock at once.
 */
const VALIDITY = sequence(
  der(0x17, text('200101000000Z')),
  der(0x18, text('99991231235959Z')),
);
/** Basic constraints, critical and empty: it signs no other certificate. */
const EXTENSIONS = der(
  0xa3,
  sequence(
    sequence(oid('551d13'), der(0x01, Uint8Array.of(0xff)), der(0x04, sequence())),
  ),
);

export function createOwnCertificate(): { certificate: string; key: string } {
  const { privateKey } = generateKeyPairSync('ec', { namedCurve: 'P-256' });
  const serial = randomBytes(16);
  // A serial number is positive and has no leading zero byte.
  serial[0] = ((serial[0] ?? 0) & 0x3f) | 0x40;
  const body = sequence(
    der(0xa0, der(0x02, Uint8Array.of(2))),
    der(0x02, serial),
    ECDSA_WITH_SHA256,
    NAME,
    VALIDITY,
    NAME,
    createPublicKey(privateKey).export({ type: 'spki', format: 'der' }),
    EXTENSIONS,
  );
  const signed = sequence(
    body,
    ECDSA_WITH_SHA256,
    bits(sign('sha256', body, privateKey)),
  );
  const lines =
    Buffer.from(signed)
      .toString('base64')
      .match(/.{1,64}/g) ?? [];
  return {
    certificate: `-----BEGIN CERTIFICATE-----\n${lines.join('\n')}\n-----END CERTIFICATE-----\n`,
    key: privateKey.export({ type: 'pkcs8', format: 'pem' }).toString(),
  };
}
