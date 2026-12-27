import type {
  ConnectCode,
  ConnectFailure,
} from '../../../contracts/src/connect/refusal.ts';
import {
  type ConnectStep,
  type ConnectStepRequest,
  type ConnectStepResult,
  ConnectStepResultSchema,
} from '../../../contracts/src/connect/step.ts';

export type ConnectMachine = {
  /** Its name in the fleet, the same on every call. */
  name: string;
  /** Addresses the others may find it at, before its own: the host name SSH uses, for one. */
  addresses?: readonly string[];
  /** Runs a `bash` script there, given on stdin, and passes on what it writes. */
  run(input: {
    script: string;
    signal: AbortSignal;
    onOutput(chunk: Uint8Array, channel: 'stdout' | 'stderr'): void;
  }): Promise<{ exitCode: number }>;
};

/**
 * One step at most. Starting a service waits up to a minute for each of two halves, and the agent then up
 * to 45 seconds for its broker; past that a machine hangs rather than works.
 */
const STEP_MS = 4 * 60_000;
/** An answer is a signed manifest at the most; more is not an answer. */
const MAX_ANSWER_BYTES = 4 * 1024 * 1024;
/** The program ends with this where there is none; a shell says the same of a missing command. */
const NOT_THERE = 127;
/** A release that has no such command ends with this. */
const UNKNOWN_COMMAND = 1;

/** Why a machine is not connected, on its way to the outcome. */
export class Refused extends Error {
  readonly failure: ConnectFailure;
  constructor(code: ConnectCode, reason: string) {
    super(reason);
    this.failure = { code, reason: reason.slice(0, 1024) || 'It gave no reason.' };
  }
}

/** The request goes in through stdin of the program: a list of processes shows none of it. */
const scriptOf = (request: object): string => `program="$HOME/.local/bin/stitchwire"
[ -x "$program" ] || exit ${NOT_THERE}
exec "$program" connect --request - <<'STITCHWIRE_REQUEST'
${JSON.stringify(request)}
STITCHWIRE_REQUEST
`;

/** The answer among whatever a shell of that machine wrote around it. */
function answerIn(output: string): ConnectStepResult | null {
  for (const line of output.split('\n').reverse()) {
    if (!line.startsWith('{"step":')) continue;
    try {
      const result = ConnectStepResultSchema.safeParse(JSON.parse(line));
      if (result.success) return result.data;
    } catch {
      // A cut line is not the answer; one before it may be.
    }
  }
  return null;
}

export type Answer<S extends ConnectStep> = Extract<ConnectStepResult, { step: S }>;
export type StepInput<S extends ConnectStep> = Omit<
  Extract<ConnectStepRequest, { step: S }>,
  'v' | 'step' | 'name'
>;
const answers = <S extends ConnectStep>(
  result: ConnectStepResult,
  step: S,
): result is Answer<S> => result.step === step;

/** What the end of a program says when it said nothing itself. */
function withoutAnswer(exitCode: number): Refused {
  if (exitCode === NOT_THERE)
    return new Refused('not-installed', 'StitchWire is not installed there.');
  if (exitCode === UNKNOWN_COMMAND)
    return new Refused(
      'not-installed',
      'Its StitchWire does not know how to connect machines. Update it there.',
    );
  // Killed there, or a caller that passes on how its SSH ended: nobody knows how far the step came.
  return new Refused(
    'machine-unavailable',
    `The step ended there without an answer (exit code ${exitCode}).`,
  );
}

/** One step on one machine. It rejects with `Refused`, in the words of that machine where it has any. */
export async function askMachine<S extends ConnectStep>(
  machine: ConnectMachine,
  step: S,
  input: StepInput<S>,
  signal: AbortSignal | undefined,
): Promise<Answer<S>> {
  const chunks: Uint8Array[] = [];
  let bytes = 0;
  const deadline = AbortSignal.timeout(STEP_MS);
  let exitCode: number;
  try {
    ({ exitCode } = await machine.run({
      script: scriptOf({ v: 1, step, name: machine.name, ...input }),
      signal: signal ? AbortSignal.any([signal, deadline]) : deadline,
      onOutput(chunk, channel) {
        if (channel !== 'stdout') return;
        bytes += chunk.byteLength;
        if (bytes <= MAX_ANSWER_BYTES) chunks.push(chunk);
      },
    }));
  } catch (error) {
    if (deadline.aborted)
      throw new Refused('machine-unavailable', 'It did not finish in time.');
    const text = error instanceof Error ? error.message : String(error);
    throw new Refused('machine-unavailable', text);
  }
  const answer = answerIn(Buffer.concat(chunks).toString('utf8'));
  if (answer === null) throw withoutAnswer(exitCode);
  if (answer.step === 'refused')
    throw new Refused(answer.failure.code, answer.failure.reason);
  if (!answers(answer, step))
    throw new Refused('failed', 'It answered another question.');
  return answer;
}
