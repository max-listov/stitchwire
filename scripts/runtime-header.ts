/**
 * The first two lines of the standalone runtime. The command is one file that both `sh` and Bun read,
 * so it starts where Bun is installed but not on PATH: `#!/usr/bin/env bun` failed there before the
 * runtime's first line of code, and a Mac with Bun in `~/.bun/bin` is such a machine until its shell
 * profile is changed.
 */

/** What Bun puts first in its output: the file is built already and is run without being parsed again. */
const BUILT_MARK = '// @bun';

/** Where `sh` looks for Bun, in order: PATH, Bun's own installer, then the usual system places. */
export const BUN_PLACES = [
  '$(command -v bun)',
  '${HOME:-}/.bun/bin/bun',
  '/usr/local/bin/bun',
  '/opt/homebrew/bin/bun',
] as const;

export const BUN_NOT_FOUND =
  'stitchwire: bun not found: install it first (https://bun.sh) or add it to PATH';

/**
 * To Bun the second line is a comment that begins with its mark. To `sh` it is a list of commands: the
 * mark names a directory, which cannot be run, and says so into /dev/null; then the first Bun found
 * replaces the shell and reads this same file. Bun looks for the mark on this line only, so the shell
 * part cannot stand above it.
 */
export function runtimeHeader(places: readonly string[] = BUN_PLACES): string {
  const candidates = places.map((place) => `"${place}"`).join(' ');
  return [
    '#!/bin/sh',
    `${BUILT_MARK} 2>/dev/null; for bun in ${candidates}; do [ -f "$bun" ] && [ -x "$bun" ] && exec "$bun" "$0" "$@"; done; echo "${BUN_NOT_FOUND}" >&2; exit 127`,
    '',
  ].join('\n');
}

/** Replaces the head Bun gave to the bundle; a bundle with another head is refused, not guessed at. */
export function withRuntimeHeader(built: string): string {
  const head = /^(?:#![^\n]*\n)?\/\/ @bun\n/.exec(built)?.[0];
  if (head === undefined)
    throw new Error(`Runtime bundle does not begin with "${BUILT_MARK}"`);
  return runtimeHeader() + built.slice(head.length);
}
