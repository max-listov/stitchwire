/**
 * Connects the machines of one person: a fleet of their own, without a domain, a certificate to buy or
 * a file to carry. It runs on the machine in front of the person and reaches the others by whatever
 * they already have, as a rule SSH. Each machine does its own steps with its own StitchWire
 * (`stitchwire connect`); this decides which one does what, and carries between them only what is public.
 *
 * Every call may be repeated. It finds what is done and goes on, so an interrupted one needs no repair
 * and a further machine is added by the same call with one machine more in it.
 */

import {
  type ConnectAccess,
  ConnectAccessSchema,
} from '../../../contracts/src/connect/access.ts';
import type {
  ConnectCode,
  ConnectFailure,
} from '../../../contracts/src/connect/refusal.ts';
import {
  ConnectAddressSchema,
  type ConnectRuntime,
  type ConnectStep,
} from '../../../contracts/src/connect/step.ts';
import { NodeIdSchema } from '../../../contracts/src/protocol/identity.ts';
import { firstIssue } from '../../../contracts/src/protocol/schema-parse.ts';
import {
  type Answer,
  askMachine,
  type ConnectMachine,
  Refused,
  type StepInput,
} from './ask.ts';
import { choose } from './choose.ts';

export type ConnectEvent = {
  machine: string;
  step: ConnectStep;
  state: 'started' | 'done' | 'failed';
};

export type ConnectedMachine =
  | { name: string; status: 'connected'; runtime: ConnectRuntime }
  | { name: string; status: 'failed'; failure: ConnectFailure };

export type ConnectOutcome = {
  /** `connected` when every machine is, and each answered every other. */
  status: 'connected' | 'incomplete';
  /** The machine the broker stands on; null when it did not come to that. */
  broker: string | null;
  machines: ConnectedMachine[];
};

export type ConnectOptions = {
  /** The machine this runs on. */
  here: ConnectMachine;
  others: readonly ConnectMachine[];
  /** What an application needs between them. */
  access?: Partial<ConnectAccess>;
  signal?: AbortSignal;
  onEvent?(event: ConnectEvent): void;
};

/** As many addresses as a machine tries; the ones the caller gave come first. */
const MAX_ADDRESSES = 32;

/** One call: which machines are still in it, and what became of the others. */
class Connecting {
  readonly #options: ConnectOptions;
  readonly #machines: readonly ConnectMachine[];
  readonly #results = new Map<ConnectMachine, ConnectedMachine>();
  broker: string | null = null;

  constructor(options: ConnectOptions) {
    this.#options = options;
    this.#machines = [options.here, ...options.others];
  }

  /** The machines nothing is decided about yet. */
  left(): ConnectMachine[] {
    return this.#machines.filter((machine) => !this.#results.has(machine));
  }

  fail(machine: ConnectMachine, error: unknown): void {
    if (this.#results.has(machine)) return;
    const failure: ConnectFailure = this.#options.signal?.aborted
      ? { code: 'cancelled', reason: 'It was stopped.' }
      : error instanceof Refused
        ? error.failure
        : { code: 'failed', reason: String(error).slice(0, 1024) };
    this.#results.set(machine, { name: machine.name, status: 'failed', failure });
  }

  connected(machine: ConnectMachine, runtime: ConnectRuntime): void {
    this.#results.set(machine, { name: machine.name, status: 'connected', runtime });
  }

  outcome(): ConnectOutcome {
    const machines = this.#machines.flatMap(
      (machine) => this.#results.get(machine) ?? [],
    );
    const isWhole = machines.every(({ status }) => status === 'connected');
    return {
      status: isWhole ? 'connected' : 'incomplete',
      broker: this.broker,
      machines,
    };
  }

  /** The end for everybody who is still in the call. */
  stop(code: ConnectCode, reason: string): ConnectOutcome {
    for (const machine of this.left()) this.fail(machine, new Refused(code, reason));
    return this.outcome();
  }

  async ask<S extends ConnectStep>(
    machine: ConnectMachine,
    step: S,
    input: StepInput<S>,
  ): Promise<Answer<S>> {
    const { signal, onEvent } = this.#options;
    const tell = (state: ConnectEvent['state']) =>
      onEvent?.({ machine: machine.name, step, state });
    tell('started');
    try {
      const answer = await askMachine(machine, step, input, signal);
      tell('done');
      return answer;
    } catch (error) {
      tell('failed');
      throw error;
    }
  }

  /** The same step on several machines at once. One that fails leaves the call with its reason. */
  async each<S extends ConnectStep>(
    machines: readonly ConnectMachine[],
    step: S,
    inputFor: (machine: ConnectMachine) => StepInput<S>,
  ): Promise<{ machine: ConnectMachine; answer: Answer<S> }[]> {
    const done = await Promise.all(
      machines.map(async (machine) => {
        try {
          return [{ machine, answer: await this.ask(machine, step, inputFor(machine)) }];
        } catch (error) {
          this.fail(machine, error);
          return [];
        }
      }),
    );
    return done.flat();
  }
}

/** What is wrong with the call itself, before any machine is asked. */
function mistakeIn({ here, others, access }: ConnectOptions): string | null {
  const machines = [here, ...others];
  if (others.length === 0) return 'Name at least one other machine.';
  if (new Set(machines.map(({ name }) => name)).size !== machines.length)
    return 'Two machines have the same name.';
  for (const { name, addresses = [] } of machines) {
    if (!NodeIdSchema.safeParse(name).success)
      return `${name} cannot be the name of a machine: small letters, digits and dashes only.`;
    const wrong = addresses.find(
      (address) => !ConnectAddressSchema.safeParse(address).success,
    );
    if (wrong !== undefined) return `${wrong} is not an address.`;
  }
  const parsed = ConnectAccessSchema.safeParse(access ?? {});
  return parsed.success ? null : firstIssue(parsed.error);
}

export async function connectMachines(options: ConnectOptions): Promise<ConnectOutcome> {
  const { here, others } = options;
  const call = new Connecting(options);
  const mistake = mistakeIn(options);
  if (mistake !== null) return call.stop('invalid-request', mistake);
  const access = ConnectAccessSchema.parse(options.access ?? {});

  const looked = await call.each([here, ...others], 'look', () => ({}));
  const { refused, roles } = choose(
    looked.map(({ machine, answer }) => ({ machine, look: answer })),
    here,
  );
  for (const [machine, reason] of refused) call.fail(machine, reason);
  if (roles instanceof Refused)
    return call.stop(roles.failure.code, roles.failure.reason);
  const [signer, host] = [roles.signer.machine, roles.host.machine];
  call.broker = host.name;
  if (call.left().length < 2)
    return call.stop('not-attempted', 'There is no other machine to connect it to.');

  const runtimes = new Map<ConnectMachine, ConnectRuntime>();
  let asked = signer;
  try {
    const members = call.left().map(({ name }) => name);
    const { trust, bundle } = await call.ask(signer, 'sign', { members, access });
    asked = host;
    const hosted = await call.ask(host, 'host', { trust, bundle, access });
    runtimes.set(host, hosted.runtime);
    const { port, certificate } = hosted;
    const addresses = [...new Set([...(host.addresses ?? []), ...hosted.addresses])];
    const joined = await call.each(
      call.left().filter((machine) => machine !== host),
      'join',
      () => ({
        ...{ trust, bundle, access },
        broker: {
          ...{ id: host.name, port, certificate },
          addresses: addresses.slice(0, MAX_ADDRESSES),
        },
      }),
    );
    const nodes = joined.map(({ machine, answer }) => ({
      id: machine.name,
      tokenSha256: answer.tokenSha256,
    }));
    const taken: string[] =
      nodes.length === 0 ? [] : (await call.ask(host, 'admit', { nodes })).taken;
    for (const { machine } of joined)
      if (taken.includes(machine.name))
        call.fail(
          machine,
          new Refused(
            'name-taken',
            `Another machine is connected as ${machine.name} now.`,
          ),
        );
    const admitted = call.left().filter((machine) => machine !== host);
    for (const { machine, answer } of await call.each(admitted, 'start', () => ({})))
      runtimes.set(machine, answer.runtime);
  } catch (error) {
    // The key, the broker and its roster are everybody's: without one of them nobody is connected.
    call.fail(asked, error);
    return call.stop(
      'not-attempted',
      `It waits for ${asked.name}, which did not finish.`,
    );
  }

  const up = call.left();
  if (up.length < 2) return call.stop('not-attempted', 'No other machine is connected.');
  const checked = await call.each(up, 'check', (machine) => ({
    others: up.filter((other) => other !== machine).map(({ name }) => name),
  }));
  for (const { machine } of checked) {
    const runtime = runtimes.get(machine);
    if (runtime !== undefined) call.connected(machine, runtime);
  }
  return call.outcome();
}
