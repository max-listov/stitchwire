/** Where the node's configuration file came from, and the mode it holds now. */

import { statSync } from 'node:fs';

import type { ConfigOrigin } from './agent-contract.ts';
export function configReport(
  origin: ConfigOrigin | undefined,
): { path: string; mode: string | null; sha256?: string } | null {
  if (origin === undefined) return null;
  const { path, sha256 } = origin;
  const loaded = { path, ...(sha256 !== undefined && { sha256 }) };
  try {
    return {
      ...loaded,
      mode: (statSync(path).mode & 0o777).toString(8).padStart(3, '0'),
    };
  } catch {
    // The file was moved or deleted after the agent read it — worth saying, not worth crashing over.
    return { ...loaded, mode: null };
  }
}
