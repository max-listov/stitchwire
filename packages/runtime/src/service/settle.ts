import type { Half } from './half.ts';

/** A service of this installation that stands on this machine, and whether its owner wants it to run. */
export type StandingHalf = { half: Half; isWanted: boolean };

/** Restarting a service ends what runs inside it, the command that asked for it too, halfway through. */
export async function assertOutside(half: Half): Promise<void> {
  if (await half.owns(process.pid))
    throw new Error(
      `this command runs inside ${half.name}, which it has to restart: run it from a terminal or over SSH`,
    );
}

/**
 * What an installer needs after it has replaced the program: every service that is to run follows it,
 * in the order given. One that its owner stopped follows it too and stays stopped, and nothing that was
 * not there appears. It rejects with one sentence, and the installer puts the version before in its place again.
 */
export async function settle(
  standing: readonly StandingHalf[],
  options: {
    version: string;
    /** Why this version may not run on this node, or null. Receives `say` to report silent-broker notices. */
    aboveCeiling: (say?: (line: string) => void) => Promise<string | null>;
    say: (line: string) => void;
  },
): Promise<void> {
  const { version, aboveCeiling, say } = options;
  const behind: Half[] = [];
  const stopped: Half[] = [];
  for (const { half, isWanted } of standing) {
    // Asked of every one: it refuses what an installation would, a foreign command for example.
    const isCurrent = await half.isCurrent();
    if (!isWanted) {
      stopped.push(half);
      continue;
    }
    // Nobody answers: it does not run as it should, whatever its files say.
    const runs = await half.read(AbortSignal.timeout(5_000)).catch(() => null);
    if (runs?.version !== version || !isCurrent) behind.push(half);
  }
  // Everything that can refuse comes before the first change. Nothing is asked of the brokers while all
  // is well: one that is away must not fail a repeat.
  if (behind.some(({ role }) => role === 'agent')) {
    const reason = await aboveCeiling(say);
    if (reason !== null) throw new Error(`${version} may not run here: ${reason}`);
  }
  for (const half of behind) await assertOutside(half);
  for (const half of behind) {
    await half.install();
    say(`${half.name} runs ${version}`);
  }
  // Nothing was started, so there is nobody to ask: a repeat finds it as it should be and says nothing.
  for (const half of stopped) {
    const { action } = await half.install({ keepStopped: true });
    if (action !== 'unchanged') say(`${half.name} is ${version} and stays stopped`);
  }
}
