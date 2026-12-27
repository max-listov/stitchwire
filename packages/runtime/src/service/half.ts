/**
 * One half of the wire as a service of this machine, whoever supervises it: how it is asked which
 * release it runs, and what makes a new one ready.
 */

import type { ServiceReady } from 'stitchkit/service-host';
import { readBrokerLiveness } from '../../../local-client/src/broker-health.ts';
import { createNodeDefaultWireClient } from '../../../local-client/src/client.ts';
import { ownAddress } from '../broker/own-address.ts';
import type { BrokerConfig } from '../config/broker.ts';
import { brokerFetch } from '../transport/pinned.ts';

/** The verb that starts it, which is also the last word of its process name: `stitchwire-agent`. */
export type HalfRole = 'agent' | 'broker';

/** What a running half says of itself; a broker holds no lane and is connected to nothing. */
export type HalfReading = { version: string | null; connected: boolean | null };

/** Asks a half once. It rejects while nobody answers. */
export type ReadHalf = (signal: AbortSignal) => Promise<HalfReading>;

/** An agent on this machine answers in milliseconds; a door nobody holds refuses at once. */
const LOCAL_DEADLINE_MS = 3_000;

/** What a person or an installation is told about a half without asking the half itself. */
export type HalfStatus = {
  installed: boolean;
  running: boolean;
  pid: number | null;
  /** Why the last process ended; null when it ended well or never ran. */
  lastExit: string | null;
  /** An installation was cut off before the half ran again: `install` finishes it. */
  unfinished: boolean;
  /** Where its log is: a file or the command that shows it. */
  log: string;
  /** What is not as it should be, in a sentence. */
  remark: string | null;
};

export interface Half {
  /** What the supervisor calls it. */
  readonly name: string;
  readonly role: HalfRole;
  readonly read: ReadHalf;
  /** The file its process runs, by the name a list of processes shows. */
  readonly program: string;
  status(): Promise<HalfStatus>;
  /** Whether the program of this release is the one that is installed and runs. */
  isCurrent(): Promise<boolean>;
  /**
   * Installs, updates or moves it and waits for its answer; on failure the earlier one runs again. With
   * `keepStopped` one that its owner stopped is updated too, and stays stopped.
   */
  install(options?: { keepStopped?: boolean }): Promise<{
    action: 'installed' | 'updated' | 'unchanged';
    pid: number | null;
  }>;
  /** Whether a process belongs to the service: whoever restarts it from inside ends itself. */
  owns(pid: number): Promise<boolean>;
  uninstall(): Promise<boolean>;
}

/** The agent behind this Unix door. */
export function agentReading(socketPath: () => string): ReadHalf {
  return async (signal) => {
    using wire = createNodeDefaultWireClient({ socketPath: socketPath() });
    const { version, connected } = await wire.status({
      signal: AbortSignal.any([signal, AbortSignal.timeout(LOCAL_DEADLINE_MS)]),
    });
    return { version, connected };
  };
}

/** The broker of this configuration, asked on its own machine. */
export function brokerReading(
  config: () => Pick<BrokerConfig, 'host' | 'port' | 'tls'>,
): ReadHalf {
  return async (signal) => {
    const { url, certificate } = ownAddress(config());
    const { brokerVersion } = await readBrokerLiveness(url, {
      timeoutMs: LOCAL_DEADLINE_MS,
      signal,
      fetch: brokerFetch(certificate),
    });
    return { version: brokerVersion, connected: null };
  };
}

/** What the half says now, or null when nobody answers. */
export async function readingNow(read: ReadHalf): Promise<HalfReading | null> {
  try {
    return await read(AbortSignal.timeout(LOCAL_DEADLINE_MS));
  } catch {
    // A dead door, an unusable configuration and a silent process are one answer: it does not run.
    return null;
  }
}

/**
 * The half runs this release. A node that was on the wire before has to be on it again: a new agent
 * that starts and reaches no broker is a node the fleet has lost.
 */
export function readyAs(
  version: string,
  read: ReadHalf,
  wasConnected: () => boolean,
): ServiceReady {
  return async (signal) => {
    const reading = await read(signal);
    if (reading.version !== version) return 'outdated';
    if (wasConnected() && reading.connected !== true)
      throw new Error('it did not reconnect to a broker');
    return 'current';
  };
}
