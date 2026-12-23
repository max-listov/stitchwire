/** Manifest fields that govern the documented Node/Bun floor and peer requirements for `@stitchwire/client`. */
export type ClientSupportManifest = {
  engines: { node: string; bun: string };
  peerDependencies: Record<string, string>;
};

type SemverTuple = readonly [major: number, minor: number, patch: number];

type ParsedFloor = {
  raw: string;
  tuple: SemverTuple;
  requiresFullSemver: boolean;
};

type VersionMention = {
  matched: string;
  tuple: SemverTuple;
  complete: boolean;
};

const FLOOR_PATTERN = /^>=(\d+)(?:\.(\d+))?(?:\.(\d+))?$/;
const CLIENT_INSTALL_PATTERN = /\b(?:bun\s+add|npm\s+(?:install|i))\b([^\n`]+)/g;

// Match Node.js runtime version mentions while ignoring lowercase network-node references like "node 1".
const NODE_VERSION_PATTERNS = [
  /(?<![A-Za-z0-9])(?:Node(?:\.js)?(?:\s*(?:>=|≥)\s*|\s+v?)|node(?:\.js(?:\s*(?:>=|≥)\s*|\s+v?)|\s*(?:>=|≥)\s*|\s+v))(\d+)(?:\.(\d+))?(?:\.(\d+))?(?!\.\d)(?!\d)/g,
  /(?<![A-Za-z0-9])node\s+(\d+)(?:\.(\d+)(?:\.(\d+))?|(?=\+))(?!\.\d)(?!\d)/g,
] as const;

const BUN_VERSION_PATTERN =
  /(?<![A-Za-z0-9])bun(?:\s*(?:>=|≥)\s*|\s+v?)(\d+)(?:\.(\d+))?(?:\.(\d+))?(?!\.\d)(?!\d)/gi;

const CLIENT_SUBJECT_PATTERN =
  /(?:@stitchwire\/client(?![/\w-])|\bthe\s+(?:client\s+|transport\s+)?sdk\b)/i;
const FALSE_WITHOUT_STITCHKIT_AFTER_SUBJECT = new RegExp(
  `${CLIENT_SUBJECT_PATTERN.source}[^.!?\n;]*?\\b(?:` +
    'works\\s+(?:standalone\\s+)?without\\s+stitchkit(?!\\s+(?:service\\s+)?contracts?\\b)|' +
    'standalone\\s+without\\s+stitchkit(?!\\s+(?:service\\s+)?contracts?\\b)|' +
    "(?:does\\s+not|doesn't)\\s+(?:require|need|depend\\s+on)\\s+stitchkit(?!\\s+(?:service\\s+)?contracts?\\b)|" +
    '(?:requires?|needs?|has)\\s+no\\s+stitchkit(?!\\s+(?:service\\s+)?contracts?\\b)|' +
    '(?:no|zero)\\s+stitchkit\\s+(?:dependency|dependencies|required)|' +
    'without\\s+(?:installing|needing|requiring)\\s+stitchkit(?!\\s+(?:service\\s+)?contracts?\\b)|' +
    'without\\s+stitchkit(?!\\s+(?:service\\s+)?contracts?\\b)' +
    ')',
  'i',
);
const FALSE_WITHOUT_STITCHKIT_BEFORE_SUBJECT =
  /\bwithout\s+stitchkit(?!\s+(?:service\s+)?contracts?\b)[^.!?\n;]*,\s*@stitchwire\/client(?![/\w-])/i;

function parseFloor(spec: string, runtime: 'Node' | 'Bun'): ParsedFloor {
  const trimmed = spec.trim();
  const match = FLOOR_PATTERN.exec(trimmed);
  if (match === null)
    throw new Error(`Invalid ${runtime} engine floor in package manifest: ${spec}`);
  const major = Number(match[1]);
  const minor = match[2] === undefined ? 0 : Number(match[2]);
  const patch = match[3] === undefined ? 0 : Number(match[3]);
  return {
    raw: trimmed.slice(2),
    tuple: [major, minor, patch],
    requiresFullSemver: minor > 0 || patch > 0,
  };
}

function compareTuples(left: SemverTuple, right: SemverTuple): number {
  if (left[0] !== right[0]) return left[0] - right[0];
  if (left[1] !== right[1]) return left[1] - right[1];
  return left[2] - right[2];
}

function decodePercentRuns(text: string): string {
  return text.replace(/(?:%[0-9A-Fa-f]{2})+/g, (encoded) => {
    try {
      return decodeURIComponent(encoded);
    } catch {
      return encoded;
    }
  });
}

function normalizeForVersionScan(readme: string): string {
  return decodePercentRuns(readme)
    .replace(/&ge;/gi, '≥')
    .replace(/&gt;/gi, '>')
    .replace(/\s+/g, ' ');
}

function collectMentions(text: string, patterns: readonly RegExp[]): VersionMention[] {
  const mentions: VersionMention[] = [];
  for (const source of patterns) {
    const pattern = new RegExp(source.source, source.flags);
    for (const match of text.matchAll(pattern)) {
      const major = Number(match[1]);
      const minor = match[2] === undefined ? 0 : Number(match[2]);
      const patch = match[3] === undefined ? 0 : Number(match[3]);
      mentions.push({
        matched: match[0],
        tuple: [major, minor, patch],
        complete: match[2] !== undefined && match[3] !== undefined,
      });
    }
  }
  return mentions;
}

function assertRuntimeMentions(
  mentions: readonly VersionMention[],
  floor: ParsedFloor,
  runtime: 'Node' | 'Bun',
  label: string,
): void {
  if (mentions.length === 0) {
    throw new Error(`${label} is missing the ${runtime} ${floor.raw} support floor`);
  }
  let hasExactFloor = false;
  for (const mention of mentions) {
    const cmp = compareTuples(mention.tuple, floor.tuple);
    if (cmp < 0) {
      throw new Error(
        `${label} understates the ${runtime} support floor: found "${mention.matched}", manifest requires >=${floor.raw}`,
      );
    }
    if (floor.requiresFullSemver && !mention.complete) {
      throw new Error(
        `${label} omits minor/patch in ${runtime} support floor: found "${mention.matched}", manifest requires >=${floor.raw}`,
      );
    }
    if (cmp === 0 && (!floor.requiresFullSemver || mention.complete)) {
      hasExactFloor = true;
    }
  }
  if (!hasExactFloor) {
    throw new Error(
      `${label} support floor differs from package engines: expected ${runtime} ${floor.raw}`,
    );
  }
}

function stripVersionSuffix(specifier: string): string {
  const versionAt = specifier.indexOf('@', specifier.startsWith('@') ? 1 : 0);
  return versionAt === -1 ? specifier : specifier.slice(0, versionAt);
}

function extractClientInstallCommands(readme: string): string[][] {
  const commands: string[][] = [];
  const pattern = new RegExp(CLIENT_INSTALL_PATTERN.source, CLIENT_INSTALL_PATTERN.flags);
  for (const match of readme.matchAll(pattern)) {
    const rawArgs = (match[1] ?? '').replace(/\s+#.*$/, '').trim();
    if (rawArgs === '') continue;
    const packages = rawArgs
      .split(/\s+/)
      .filter((token) => token !== '' && !token.startsWith('-'))
      .map(stripVersionSuffix);
    if (packages.includes('@stitchwire/client')) {
      commands.push(packages);
    }
  }
  return commands;
}

function assertPeerDocumentation(
  readme: string,
  peerDependencies: Record<string, string>,
  label: string,
): void {
  const requiredPeers = Object.keys(peerDependencies);
  if (requiredPeers.length === 0) return;

  for (const peer of requiredPeers) {
    const escaped = peer.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    if (!new RegExp(`(?<![A-Za-z0-9_-])${escaped}(?![A-Za-z0-9_-])`, 'i').test(readme)) {
      throw new Error(`${label} must document required peer dependency "${peer}"`);
    }
  }

  const installCommands = extractClientInstallCommands(readme);
  if (installCommands.length === 0) {
    throw new Error(
      `${label} must include an install command for @stitchwire/client with its peer dependencies (${requiredPeers.join(', ')})`,
    );
  }
  for (const packages of installCommands) {
    const missing = requiredPeers.filter((peer) => !packages.includes(peer));
    if (missing.length > 0) {
      throw new Error(
        `${label} install command for @stitchwire/client omits required peer dependencies: ${missing.join(', ')}`,
      );
    }
  }
}

function assertNoFalseStandaloneStitchKitClaim(
  readme: string,
  peerDependencies: Record<string, string>,
  label: string,
): void {
  if (!('stitchkit' in peerDependencies)) return;
  // Split at sentence and contrastive clause boundaries so a truthful contrast ("@stitchwire/client
  // declares stitchkit as a peer, while direct HTTP-over-Unix works without StitchKit") stays allowed
  // while claiming `@stitchwire/client` itself works without StitchKit fails.
  const clauses = readme
    .replace(/`/g, '')
    .split(/[.!?\n;]+|\b(?:whereas|while|but)\b|—|--/i)
    .map((clause) => clause.replace(/\s+/g, ' ').trim())
    .filter((clause) => clause !== '');
  for (const clause of clauses) {
    if (
      FALSE_WITHOUT_STITCHKIT_AFTER_SUBJECT.test(clause) ||
      FALSE_WITHOUT_STITCHKIT_BEFORE_SUBJECT.test(clause)
    ) {
      throw new Error(
        `${label} must not claim @stitchwire/client works without its required stitchkit peer dependency: "${clause}"`,
      );
    }
  }
}

function assertSharedClientSupport(
  readme: string,
  manifest: ClientSupportManifest,
  label: string,
): {
  node: ParsedFloor;
  bun: ParsedFloor;
} {
  const node = parseFloor(manifest.engines.node, 'Node');
  const bun = parseFloor(manifest.engines.bun, 'Bun');
  const scanned = normalizeForVersionScan(readme);
  assertRuntimeMentions(
    collectMentions(scanned, NODE_VERSION_PATTERNS),
    node,
    'Node',
    label,
  );
  assertRuntimeMentions(
    collectMentions(scanned, [BUN_VERSION_PATTERN]),
    bun,
    'Bun',
    label,
  );
  assertPeerDocumentation(readme, manifest.peerDependencies, label);
  assertNoFalseStandaloneStitchKitClaim(readme, manifest.peerDependencies, label);
  return { node, bun };
}

/** The installed client README must match the engine floors and peer dependencies of `@stitchwire/client`. */
export function assertClientSupport(
  readme: string,
  manifest: ClientSupportManifest,
): void {
  const { node, bun } = assertSharedClientSupport(readme, manifest, 'packed README');
  if (!readme.replace(/\s+/g, ' ').includes(`Node ${node.raw}+ and Bun ${bun.raw}+;`)) {
    throw new Error('packed README support floor differs from package engines');
  }
}

/** The root repository README must match the engine floors and peer dependencies of `@stitchwire/client`. */
export function assertRootReadmeClientSupport(
  readme: string,
  manifest: ClientSupportManifest,
): void {
  assertSharedClientSupport(readme, manifest, 'root README');
}
