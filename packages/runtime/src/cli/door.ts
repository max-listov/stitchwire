/** Reaching the local agent: its socket path and a client for it. */

import { existsSync } from 'node:fs';
import { UnixSocketPathSchema } from '../../../contracts/src/protocol/paths.ts';
import {
  createNodeDefaultWireClient,
  type WireClient,
} from '../../../local-client/src/client.ts';
import { loadNodeConfigIfPresent } from '../config/io.ts';
import { agentSocketOverride, paths } from '../config/paths.ts';

import { fail } from './io.ts';

function validateAgentSocketPath(path: string, source: string): string {
  const parsed = UnixSocketPathSchema.safeParse(path);
  if (parsed.success) return parsed.data;
  const issue = parsed.error.issues[0];
  throw new Error(
    `invalid agent socket path from ${source}: ${issue?.message ?? 'invalid Unix socket path'}`,
    { cause: parsed.error },
  );
}

/** Talk to the local agent. Not a network call: the socket file is the whole address, so there is
 *  no host, port or credential to get wrong here. Defers omitted `call`/`stream` deadlines to the
 *  running agent's `defaultTimeoutMs` instead of substituting the SDK's 30s client default. */
export function localClient(): WireClient {
  let socketPath: string;
  try {
    socketPath = agentSocketPath();
  } catch (error) {
    fail(error instanceof Error ? error.message : String(error));
  }
  if (!existsSync(socketPath)) {
    fail(
      `no agent socket at ${socketPath} — is 'stitchwire agent' running on this machine?`,
    );
  }
  return createNodeDefaultWireClient({ socketPath });
}

/**
 * Resolves and validates the local agent's Unix door socket path once:
 * `STITCHWIRE_AGENT_SOCKET` > `node.json` (`agentSocket`) > default `paths.agentSocket`.
 *
 * Throws on an invalid override, a corrupt/unreadable/schema-invalid `node.json`, or an invalid
 * default socket path so callers (`localClient()`, `doctor`) preserve their own refusal contracts.
 */
export function agentSocketPath(): string {
  const override = agentSocketOverride();
  if (override !== undefined)
    return validateAgentSocketPath(override, 'STITCHWIRE_AGENT_SOCKET');
  const config = loadNodeConfigIfPresent();
  if (config !== null)
    return validateAgentSocketPath(config.agentSocket, paths.nodeConfig);
  return validateAgentSocketPath(paths.agentSocket, 'default state directory');
}

/** An agent on this machine answers in milliseconds; a door nobody holds refuses at once. */
const RELEASE_DEADLINE_MS = 3_000;

/** The release of the agent that runs behind the door, or null when none answers. */
export async function runningRelease(signal: AbortSignal): Promise<string | null> {
  try {
    using wire = createNodeDefaultWireClient({ socketPath: agentSocketPath() });
    const { version } = await wire.status({
      signal: AbortSignal.any([signal, AbortSignal.timeout(RELEASE_DEADLINE_MS)]),
    });
    return version;
  } catch {
    // An unusable configuration, a dead socket and a silent agent are one answer here: none runs.
    return null;
  }
}
