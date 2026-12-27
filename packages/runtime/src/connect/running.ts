import { readFileSync } from 'node:fs';
import type { ConnectRuntime } from '../../../contracts/src/connect/step.ts';
import { createNodeDefaultWireClient } from '../../../local-client/src/client.ts';
import { ownAddress } from '../broker/own-address.ts';
import { readBrokerObservation } from '../cli/doctor-read.ts';
import { loadBrokerConfig, sha256 } from '../config/io.ts';
import type { HalfRole } from '../service/half.ts';
import type { ConnectPlace } from './place.ts';
import { ConnectRefusal } from './refusal.ts';

/**
 * How long a started agent may take to reach its broker. The broker reads its new roster within five
 * seconds and the agent dials again within ten; the rest is a slow machine that starts both programs.
 */
const CONNECT_MS = 45_000;
/** A broker looks at its file every five seconds and starts again in one or two. */
const TAKEN_UP_MS = 30_000;
/** After that, another machine is asked: its own agent may still be on its way to the broker. */
const ANSWER_MS = 30_000;
/** Between two looks. A local door answers at once, so this decides how soon a person sees the result. */
const LOOK_MS = 250;

/** Looks until there is an answer, with the clock only as a ceiling; null when it never came. */
async function eventually<T>(
  look: () => Promise<T | null>,
  ceilingMs: number,
): Promise<T | null> {
  const deadline = performance.now() + ceilingMs;
  for (;;) {
    const found = await look().catch(() => null);
    if (found !== null || performance.now() >= deadline) return found;
    await Bun.sleep(LOOK_MS);
  }
}

async function runHalf(place: ConnectPlace, role: HalfRole) {
  try {
    return await place.run(role);
  } catch (error) {
    const text = error instanceof Error ? error.message : String(error);
    throw new ConnectRefusal('service-failed', `The ${role} did not start: ${text}`, {
      cause: error,
    });
  }
}

/** The bytes a half has to run: its own file as it is now, which it may just have rewritten itself. */
const digestOf = (path: string): string => sha256(readFileSync(path));

/** The broker of this machine, answering and with the roster and the rights its file has now. */
export async function runBroker(place: ConnectPlace): Promise<void> {
  const { brokerConfig } = place.files;
  await runHalf(place, 'broker');
  const { url, certificate } = ownAddress(loadBrokerConfig(brokerConfig));
  const current = await eventually(async () => {
    const { configSha256 } = await readBrokerObservation(url, certificate);
    return configSha256 === digestOf(brokerConfig) || null;
  }, TAKEN_UP_MS);
  if (current === null)
    throw new ConnectRefusal(
      'service-failed',
      'The broker runs and did not take up its new settings.',
    );
}

/** The agent of this machine, running with its settings of now and connected to its broker. */
export async function runAgent(place: ConnectPlace): Promise<ConnectRuntime> {
  const { agentSocket, nodeConfig } = place.files;
  const { program } = await runHalf(place, 'agent');
  using wire = createNodeDefaultWireClient({ socketPath: agentSocket });
  let lane: { url: string; reason: string | null } | undefined;
  const version = await eventually(async () => {
    const status = await wire.status();
    const [only] = status.lanes;
    lane = only && { url: only.url, reason: only.lastFailure?.reason ?? null };
    const isCurrent = status.config?.sha256 === digestOf(nodeConfig);
    return status.connected && isCurrent ? status.version : null;
  }, CONNECT_MS);
  if (version !== null)
    return {
      version,
      agentSocket,
      agentProcess: { executable: program, argument: 'agent' },
    };
  if (lane === undefined)
    throw new ConnectRefusal('service-failed', 'The agent started and does not answer.');
  // A program that macOS keeps from the local network sees the same silence as behind a firewall.
  const permission =
    place.platform === 'darwin'
      ? ', and that macOS lets StitchWire Service into the local network'
      : '';
  throw new ConnectRefusal(
    'broker-unreachable',
    `The broker at ${lane.url} does not let it in${lane.reason === null ? '' : ` (${lane.reason})`}. Check that a firewall lets the port through${permission}.`,
  );
}

/** Asks the others through the broker and back, as every later call goes. */
export async function assertAnswered(
  place: ConnectPlace,
  others: readonly string[],
): Promise<void> {
  using wire = createNodeDefaultWireClient({ socketPath: place.files.agentSocket });
  await Promise.all(
    others.map(async (to) => {
      let outcome = 'silent';
      const answered = await eventually(async () => {
        ({ outcome } = await wire.peerObservation({ to, mode: 'observe' }));
        return outcome === 'ok' ? outcome : null;
      }, ANSWER_MS);
      if (answered === null)
        throw new ConnectRefusal('not-answered', `${to} did not answer it (${outcome}).`);
    }),
  );
}
