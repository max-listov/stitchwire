import type { ProductDescription } from 'stitchkit/products';

/**
 * What an installer has to know about StitchWire before it is on a machine: where its releases are,
 * whose signature they carry and which command answers for it. Data only, so a screen can import it;
 * the type is checked here and does not enter the package.
 *
 * The release key is written here and nowhere else: `scripts/build-installer.ts` embeds it into
 * `contrib/install.sh`, so an application that pins this description and the standalone installer
 * trust the same signer. A key is named by the first 16 hex digits of the SHA-256 of its SPKI DER.
 */
export const product = {
  id: 'stitchwire',
  label: 'StitchWire',
  repository: 'max-listov/stitchwire',
  command: 'stitchwire',
  /** Ed25519 public keys, SPKI PEM by key id. Two only while the signing key is being replaced. */
  publicKeys: {
    '694f66be3063a492': `-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEA0MFAOg326fFnUfZakiWAzOjZaTZn4iqby+r2mntzB2c=
-----END PUBLIC KEY-----
`,
  },
} as const satisfies ProductDescription;
