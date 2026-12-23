/**
 * The candidate packet: one immutable directory holding two sealed sets.
 *
 * - `release/` is what a public release carries: the runtime, its native modules, the SDK archive and
 *   the license evidence, with a manifest and `SHA256SUMS` that name exactly those files. The manifest
 *   is `stitch-release/1`, the form every reader of a Stitch product release knows; what only this
 *   product states stands beside the common fields.
 * - `rollback/` is the previous release's binary, kept byte for byte so smoke can run the candidate
 *   against it. Its historical build metadata may be unsuitable for public distribution, so it never
 *   shares a manifest or a checksum list with the release set. Its own manifest names the release
 *   manifest's digest, so a rollback packet cannot be paired with another candidate.
 *
 * Publication uploads the release set and nothing else; smoke and the conveyor read the rollback
 * binary out of the same verified packet.
 */
import { existsSync, lstatSync, readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { parseJsonBytes } from 'stitchkit/files';
import { PRODUCT_RELEASE_SCHEMA } from 'stitchkit/products';
import { z } from 'zod';
import { product } from '../packages/client/src/product.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { RUNTIME_BUN_FLOOR } from './pack-runtime-package.ts';
import {
  assertSignedChecksums,
  MAX_SIGNATURE_FILE_BYTES,
  SIGNATURE_FILE,
} from './release-signature.ts';
import {
  DARWIN_ARCHITECTURES,
  macosAppArchive,
  nativeSidecar,
} from './runtime-assets.ts';

const Name = z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9._-]*$/);
const Version = z.string().regex(/^\d+\.\d+\.\d+$/);
const Sha256 = z.string().regex(/^[a-f0-9]{64}$/);

export const INSTALLER_ASSET = 'install.sh';

export const CANDIDATE_NOTICES = [
  { role: 'license', file: 'LICENSE' },
  { role: 'third-party-notices', file: 'THIRD_PARTY_NOTICES.txt' },
  { role: 'dependency-inventory', file: 'dependency-inventory.json' },
] as const;
/** The two sets inside a candidate directory; a release is published from the first only. */
export const CANDIDATE_LAYOUT = { release: 'release', rollback: 'rollback' };

const Bytes = z
  .number()
  .int()
  .nonnegative()
  .max(256 * 1024 * 1024);
const ReleaseRole = z.enum([
  'candidate',
  'client',
  'runtime-package',
  'candidate-native',
  'installer',
  'macos-app',
  ...CANDIDATE_NOTICES.map((entry) => entry.role),
]);
const ReleaseAssetSchema = z.strictObject({
  name: Name,
  platform: z.enum(['any', 'darwin']),
  arch: z.enum(['any', ...DARWIN_ARCHITECTURES]),
  kind: ReleaseRole,
  sha256: Sha256,
  bytes: Bytes,
});
const RollbackFileSchema = z.strictObject({
  role: z.enum(['rollback', 'rollback-native']),
  file: Name,
  bytes: Bytes,
  sha256: Sha256,
});

export const CandidateManifestSchema = z.strictObject({
  schema: z.literal(PRODUCT_RELEASE_SCHEMA),
  tool: z.literal(product.id),
  version: Version,
  builtAt: z.iso.datetime({ offset: true }),
  /** What has to be on the machine first, each at least at this version. */
  requires: z.array(z.strictObject({ tool: z.literal('bun'), version: Version })).max(1),
  assets: z.array(ReleaseAssetSchema).min(1).max(16),
  client: z.strictObject({
    package: z.literal('@stitchwire/client'),
    version: Version,
    file: Name,
    localDoor: z.number().int().positive(),
  }),
  flagDay: z.literal(true),
  runtimeContract: z.literal('exact release; operator acceptance is separate'),
  privacy: z.literal('strict-path-and-secret-scan'),
});
export type CandidateManifest = z.infer<typeof CandidateManifestSchema>;
/** One sealed file under the names both sets share; a release asset adds the machine it is for. */
export type CandidateFile = {
  role: z.infer<typeof ReleaseRole>;
  file: string;
  bytes: number;
  sha256: string;
};

export const RollbackManifestSchema = z.strictObject({
  schema: z.literal(1),
  rollback: z.strictObject({ version: Version, file: Name }),
  /** The release set this rollback was packed with: its version and its manifest's digest. */
  candidate: z.strictObject({ version: Version, manifestSha256: Sha256 }),
  privacy: z.literal('exact-released-secret-scan'),
  files: z
    .array(RollbackFileSchema)
    .min(1)
    .max(1 + DARWIN_ARCHITECTURES.length),
});
export type RollbackManifest = z.infer<typeof RollbackManifestSchema>;
export type RollbackFile = z.infer<typeof RollbackFileSchema>;

/** The runtime's file name in a release: the installer derives it from the version and never reads it. */
export function runtimeFile(version: string): string {
  return `${product.id}-${version}`;
}

/** The runtime is one Bun program for every machine; only what carries machine code names one. */
function machineOf(
  version: string,
  file: string,
): Pick<z.infer<typeof ReleaseAssetSchema>, 'platform' | 'arch'> {
  const arch = DARWIN_ARCHITECTURES.find(
    (entry) =>
      file === nativeSidecar(runtimeFile(version), entry) ||
      file === macosAppArchive(version, entry),
  );
  return arch === undefined
    ? { platform: 'any', arch: 'any' }
    : { platform: 'darwin', arch };
}

/** The release manifest create-candidate writes; every other writer of one (fixtures included) calls this. */
export function releaseManifest(input: {
  version: string;
  /** As the client package declares it; the schema refuses another package name. */
  client: { package: string; version: string; file: string; localDoor: number };
  files: readonly CandidateFile[];
  builtAt?: Date;
}): CandidateManifest {
  return CandidateManifestSchema.parse({
    schema: PRODUCT_RELEASE_SCHEMA,
    tool: product.id,
    // No protocol field. A release is fleet-wide by definition, so "which protocol does this
    // artifact speak" has exactly one answer — its own version.
    version: input.version,
    builtAt: (input.builtAt ?? new Date()).toISOString(),
    requires: [{ tool: 'bun', version: RUNTIME_BUN_FLOOR }],
    assets: input.files.map(({ role, file, bytes, sha256: digest }) => ({
      name: file,
      ...machineOf(input.version, file),
      kind: role,
      sha256: digest,
      bytes,
    })),
    client: input.client,
    /** Always true, and stated rather than computed: a rollback restores every machine or none. */
    flagDay: true,
    runtimeContract: 'exact release; operator acceptance is separate',
    privacy: 'strict-path-and-secret-scan',
  });
}

export function rollbackManifest(input: {
  rollback: RollbackManifest['rollback'];
  candidate: RollbackManifest['candidate'];
  files: RollbackFile[];
}): RollbackManifest {
  return RollbackManifestSchema.parse({
    schema: 1,
    rollback: input.rollback,
    candidate: input.candidate,
    privacy: 'exact-released-secret-scan',
    files: input.files,
  });
}

/** The manifest file's text: what is hashed is exactly what is written. */
export function manifestText(manifest: CandidateManifest | RollbackManifest): string {
  return `${JSON.stringify(manifest, null, 2)}\n`;
}

/** `SHA256SUMS` of one set: each file, then the manifest. */
export function checksumList(
  files: ReadonlyArray<{ file: string; sha256: string }>,
  manifestSha256: string,
): string {
  return [
    ...files.map((file) => `${file.sha256}  ${file.file}`),
    `${manifestSha256}  manifest.json`,
    '',
  ].join('\n');
}

function regularBytes(directory: string, name: string, max: number): Buffer {
  const path = join(directory, name);
  const stat = lstatSync(path);
  if (!stat.isFile() || stat.size > max)
    throw new Error(`candidate file is not bounded and regular: ${name}`);
  return readFileSync(path);
}

type SealedFile = { role: string; file: string; bytes: number; sha256: string };
type SealedSet<Manifest, File extends SealedFile = SealedFile> = {
  directory: string;
  manifest: Manifest;
  files: readonly File[];
  digest: string;
  listed: Map<string, string>;
};

/**
 * One set's seal: the manifest parses, `SHA256SUMS` lists every manifest file and the manifest
 * itself, each file has its listed bytes and role, and the directory holds nothing else.
 */
function verifySet<Manifest, File extends SealedFile>(
  directory: string,
  parse: (value: unknown) => Manifest,
  filesOf: (manifest: Manifest) => readonly File[],
  roleOf: (manifest: Manifest, file: string) => string | undefined,
  required: (manifest: Manifest) => ReadonlyArray<{ role: string; file: string }>,
  authenticate?: (sums: Buffer) => string[],
): SealedSet<Manifest, File> {
  const manifestBytes = regularBytes(directory, 'manifest.json', 1024 * 1024);
  const manifest = parse(parseJsonBytes(manifestBytes));
  const files = filesOf(manifest);
  const listed = new Map<string, string>();
  const checksumBytes = regularBytes(directory, 'SHA256SUMS', 16 * 1024);
  const proofs = authenticate?.(checksumBytes) ?? [];
  const sums = checksumBytes.toString();
  if (!sums.endsWith('\n')) throw new Error('truncated candidate SHA256SUMS');
  for (const line of sums.trimEnd().split('\n')) {
    const match = /^([a-f0-9]{64}) {2}([a-zA-Z0-9][a-zA-Z0-9._-]*)$/.exec(line);
    if (!match?.[1] || !match[2] || listed.has(match[2]))
      throw new Error('malformed or duplicate candidate checksum');
    listed.set(match[2], match[1]);
  }
  for (const entry of required(manifest))
    if (
      files.filter((file) => file.role === entry.role && file.file === entry.file)
        .length !== 1
    )
      throw new Error(`candidate lacks unique ${entry.role}: ${entry.file}`);
  const names = new Set<string>();
  for (const entry of files) {
    const expectedRole = roleOf(manifest, entry.file);
    if (names.has(entry.file) || expectedRole === undefined)
      throw new Error(`unexpected or duplicate candidate file: ${entry.file}`);
    names.add(entry.file);
    if (entry.role !== expectedRole)
      throw new Error(`candidate role differs: ${entry.file}`);
    const bytes = regularBytes(directory, entry.file, 256 * 1024 * 1024);
    if (
      bytes.length !== entry.bytes ||
      sha256(bytes) !== entry.sha256 ||
      listed.get(entry.file) !== entry.sha256
    )
      throw new Error(`candidate bytes or checksum differ: ${entry.file}`);
  }
  const digest = sha256(manifestBytes);
  if (listed.get('manifest.json') !== digest || listed.size !== names.size + 1)
    throw new Error('candidate manifest/checksum inventory differs');
  const actual = readdirSync(directory).sort();
  const expected = [...names, 'manifest.json', 'SHA256SUMS', ...proofs].sort();
  if (JSON.stringify(actual) !== JSON.stringify(expected))
    throw new Error('candidate directory inventory differs');
  return { directory, manifest, files, digest, listed };
}

function releaseRequired(
  manifest: CandidateManifest,
): Array<{ role: string; file: string }> {
  return [
    { role: 'candidate', file: runtimeFile(manifest.version) },
    { role: 'client', file: manifest.client.file },
    { role: 'runtime-package', file: `${runtimeFile(manifest.version)}.tgz` },
    { role: 'installer', file: INSTALLER_ASSET },
    ...CANDIDATE_NOTICES,
    ...DARWIN_ARCHITECTURES.map((arch) => ({
      role: 'candidate-native',
      file: nativeSidecar(runtimeFile(manifest.version), arch),
    })),
  ];
}

function releaseRoleOf(manifest: CandidateManifest, file: string): string | undefined {
  const required = releaseRequired(manifest).find((entry) => entry.file === file);
  if (required !== undefined) return required.role;
  if (
    DARWIN_ARCHITECTURES.some((arch) => macosAppArchive(manifest.version, arch) === file)
  )
    return 'macos-app';
  return undefined;
}

export type SealedRelease = SealedSet<CandidateManifest, CandidateFile> & {
  /** Whether the set carries a signature; one that does and does not verify never gets here. */
  signed: boolean;
};

/** The public half alone: the files a release carries. A rollback file here is unexpected by construction. */
export function verifyReleaseSet(directory: string, publicKey?: string): SealedRelease {
  // Absent is not invalid: a set under test may be unsigned, and publication refuses one that is.
  const signed = existsSync(join(directory, SIGNATURE_FILE));
  const set = verifySet(
    directory,
    (value) => CandidateManifestSchema.parse(value),
    (manifest) =>
      manifest.assets.map(({ kind, name, bytes, sha256: digest }) => ({
        role: kind,
        file: name,
        bytes,
        sha256: digest,
      })),
    releaseRoleOf,
    releaseRequired,
    (sums) => {
      if (!signed) return [];
      const signature = regularBytes(directory, SIGNATURE_FILE, MAX_SIGNATURE_FILE_BYTES);
      assertSignedChecksums(sums, signature, publicKey);
      return [SIGNATURE_FILE];
    },
  );
  return { ...set, signed };
}

function verifyRollbackSet(directory: string): SealedSet<RollbackManifest> {
  return verifySet(
    directory,
    (value) => RollbackManifestSchema.parse(value),
    (manifest) => manifest.files,
    (manifest, file) => {
      if (file === manifest.rollback.file) return 'rollback';
      // Historical rollback releases had no native modules, so they are allowed, not required.
      return DARWIN_ARCHITECTURES.some(
        (arch) => nativeSidecar(manifest.rollback.file, arch) === file,
      )
        ? 'rollback-native'
        : undefined;
    },
    (manifest) => [{ role: 'rollback', file: manifest.rollback.file }],
  );
}

export type CandidatePacket = {
  release: SealedRelease;
  rollback: SealedSet<RollbackManifest> & { binary: string };
};

/** One certified packet contract shared by publication, SDK acceptance, certification and smoke receipts. */
export function verifyCandidate(root: string, publicKey?: string): CandidatePacket {
  const entries = readdirSync(root).sort();
  const layout = Object.values(CANDIDATE_LAYOUT).sort();
  if (JSON.stringify(entries) !== JSON.stringify(layout))
    throw new Error(
      `candidate directory holds ${entries.join(', ')}, not ${layout.join(', ')}`,
    );
  for (const entry of layout)
    if (!lstatSync(join(root, entry)).isDirectory())
      throw new Error(`candidate ${entry} is not a directory`);
  const release = verifyReleaseSet(join(root, CANDIDATE_LAYOUT.release), publicKey);
  const rollback = verifyRollbackSet(join(root, CANDIDATE_LAYOUT.rollback));
  if (
    rollback.manifest.candidate.version !== release.manifest.version ||
    rollback.manifest.candidate.manifestSha256 !== release.digest
  )
    throw new Error('the rollback packet was sealed for another release set');
  return {
    release,
    rollback: {
      ...rollback,
      binary: join(rollback.directory, rollback.manifest.rollback.file),
    },
  };
}

/** What a release uploads: the release set's listed files and its `SHA256SUMS`, never the rollback packet. */
export function publishedAssets(packet: CandidatePacket): string[] {
  const { directory, listed, signed } = packet.release;
  const names = [...listed.keys(), 'SHA256SUMS'];
  if (signed) names.push(SIGNATURE_FILE);
  return names.map((name) => join(directory, name));
}
