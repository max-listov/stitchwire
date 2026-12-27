#!/usr/bin/env bun

import { basename } from 'node:path';

const ForbiddenPathPatterns = [
  { label: 'macOS user-home path', pattern: /\/Users\/[^/\s"'`]+/g },
  { label: 'Linux user-home path', pattern: /\/home\/[^/\s"'`]+/g },
  { label: 'Linux root-home path', pattern: /\/root\/[^/\s"'`]+/g },
  { label: 'Windows user-home path', pattern: /[A-Za-z]:\\Users\\[^\\\s"'`]+/g },
];

const ForbiddenSecretPatterns = [
  { label: 'private-key header', pattern: /-----BEGIN [A-Z ]+PRIVATE KEY-----/g },
  { label: 'GitHub token shape', pattern: /gh[pousr]_[A-Za-z0-9_]{20,}/g },
  { label: 'AWS access-key shape', pattern: /AKIA[0-9A-Z]{16}/g },
];

/** One wrong path in a build repeats in every module: the first ones say which it is. */
const SHOWN = 5;

/** `compiled`: a program with Bun in it, whose virtual folder is `/$bunfs/root/` and is no home of anybody. */
export type ArtifactKind = 'built' | 'compiled';

const PATTERNS = {
  built: [...ForbiddenPathPatterns, ...ForbiddenSecretPatterns],
  compiled: [
    ...ForbiddenPathPatterns.filter(({ label }) => label !== 'Linux root-home path'),
    ...ForbiddenSecretPatterns,
  ],
} satisfies Record<ArtifactKind, readonly { label: string; pattern: RegExp }[]>;

export async function assertArtifactPrivacy(
  path: string,
  kind: ArtifactKind = 'built',
): Promise<void> {
  const contents = await Bun.file(path).text();
  const patterns = PATTERNS[kind];
  const violations = patterns.flatMap(({ label, pattern }) =>
    [...contents.matchAll(pattern)].map(
      (match) => `${label} at byte ${match.index ?? 0}`,
    ),
  );
  if (violations.length > 0) {
    throw new Error(
      `${basename(path)} failed artifact privacy: ${violations.slice(0, SHOWN).join(', ')}${violations.length > SHOWN ? ` and ${violations.length - SHOWN} more` : ''}`,
    );
  }
}

if (import.meta.main) {
  const artifacts = process.argv.slice(2);
  if (artifacts.length === 0) {
    throw new Error('usage: bun scripts/artifact-privacy.ts <file>…');
  }
  for (const artifact of artifacts) await assertArtifactPrivacy(artifact);
  console.log(`artifact privacy: ${artifacts.length} file(s) green`);
}
