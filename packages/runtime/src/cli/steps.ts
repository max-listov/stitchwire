/**
 * Single CLI step reporter over StitchKit's `startCliStep`.
 *
 * Every one-shot CLI command reports one step (running -> succeeded | refused | failed) when the
 * caller's environment provides `STITCHKIT_STEPS`. Help, version, `--dry-run` and long-running
 * services (`agent`, `broker`, `events subscribe`) are excluded before this module is loaded.
 *
 * Privacy boundary: only declared `shown` fields reach the step file. Keys, broker URLs, file
 * paths, call arguments and call stdout/stderr/stdin are never placed in `shown`.
 */

import { type CliStepOptions, startCliStep } from 'stitchkit/cli';
import { z } from 'zod';
import { LocalResultSchema } from '../../../contracts/src/door/results.ts';
import { StatusResultSchema } from '../../../local-client/src/contracts.ts';
import { WireClientError } from '../../../local-client/src/errors.ts';
import { BriefStatusSchema } from './commands/status-brief-schema.ts';
import { CliExitError } from './io.ts';
import type { CliStepOutcome, CliStepRecorder } from './step-outcome.ts';

const PROGRAM = { name: 'stitchwire', title: 'StitchWire' } as const;

export const CallStepInputSchema = z.strictObject({
  node: z.string().optional(),
  command: z.string().optional(),
});

export const ServiceStatusStepEntrySchema = z.strictObject({
  name: z.string(),
  role: z.enum(['agent', 'broker']),
  version: z.string().nullable(),
  installed: z.boolean(),
  running: z.boolean(),
});

export const ServiceStatusStepOutputSchema = z.strictObject({
  services: z.array(ServiceStatusStepEntrySchema),
  running: z.number().int().nonnegative(),
});
export type ServiceStatusStepOutput = z.infer<typeof ServiceStatusStepOutputSchema>;

export const FleetShowStepOutputSchema = z.strictObject({
  serial: z.number().int().positive(),
  copy: z.enum(['full', 'slice']),
  members: z.number().int().nonnegative(),
});
export type FleetShowStepOutput = z.infer<typeof FleetShowStepOutputSchema>;

const CALL_SHOWN: NonNullable<CliStepOptions['shown']> = {
  name: 'Run remote command',
  place: '{input.node}',
  main: '{input.command}',
  result: {
    kind: 'numbers',
    items: [
      { name: 'Exit code', value: '{output.code}' },
      {
        name: 'Truncated',
        value: {
          of: '{output.truncated}',
          words: { true: 'Yes', false: 'No' },
        },
      },
    ],
  },
};

const STATUS_SHOWN: NonNullable<CliStepOptions['shown']> = {
  name: 'Node status',
  place: '{output.nodeId}',
  main: {
    of: '{output.connected}',
    words: { true: 'Connected', false: 'Disconnected' },
  },
  result: {
    kind: 'numbers',
    items: [
      { name: 'Brokers', value: '{output.lanes.length}' },
      { name: 'Nodes', value: '{output.nodes.length}' },
      { name: 'Commands', value: '{output.allow.length}' },
      { name: 'Streams', value: '{output.streams.length}' },
    ],
  },
};

const BRIEF_STATUS_SHOWN: NonNullable<CliStepOptions['shown']> = {
  name: 'Brief node status',
  main: {
    of: '{output.daemonState}',
    words: {
      running: 'Running',
      stopped: 'Stopped',
      unconfigured: 'Unconfigured',
      'not-applicable': 'Not applicable',
    },
  },
  result: {
    kind: 'numbers',
    items: [
      { name: 'Daemons', value: '{output.daemons.length}' },
      { name: 'Brokers', value: '{output.brokers.length}' },
    ],
  },
};

const NODES_SHOWN: NonNullable<CliStepOptions['shown']> = {
  name: 'Fleet nodes',
  place: '{output.nodeId}',
  main: '{output.nodes.length}',
  result: {
    kind: 'list',
    items: '{output.nodes}',
    item: {
      title: '{item.nodeId}',
      note: '{item.version}',
      value: {
        of: '{item.online}',
        words: { true: 'Online', false: 'Offline' },
      },
    },
  },
};

const SERVICE_STATUS_SHOWN: NonNullable<CliStepOptions['shown']> = {
  name: 'Service status',
  main: '{output.running}',
  result: {
    kind: 'list',
    items: '{output.services}',
    item: {
      title: '{item.name}',
      note: '{item.version}',
      value: {
        of: '{item.running}',
        words: { true: 'Running', false: 'Stopped' },
      },
    },
  },
};

const FLEET_SHOW_SHOWN: NonNullable<CliStepOptions['shown']> = {
  name: 'Fleet bundle',
  main: '{output.serial}',
  result: {
    kind: 'numbers',
    items: [
      {
        name: 'Copy',
        value: {
          of: '{output.copy}',
          words: { full: 'Full bundle', slice: 'Own slice' },
        },
      },
      { name: 'Members', value: '{output.members}' },
    ],
  },
};

/** All declared `shown` definitions, exported for schema and language invariant tests. */
export const DESCRIBED_CLI_STEPS = {
  call: {
    shown: CALL_SHOWN,
    schemas: { input: CallStepInputSchema, output: LocalResultSchema },
  },
  status: {
    shown: STATUS_SHOWN,
    schemas: { output: StatusResultSchema },
  },
  'status --brief': {
    shown: BRIEF_STATUS_SHOWN,
    schemas: { output: BriefStatusSchema },
  },
  nodes: {
    shown: NODES_SHOWN,
    schemas: { output: StatusResultSchema },
  },
  'service status': {
    shown: SERVICE_STATUS_SHOWN,
    schemas: { output: ServiceStatusStepOutputSchema },
  },
  'fleet show': {
    shown: FLEET_SHOW_SHOWN,
    schemas: { output: FleetShowStepOutputSchema },
  },
} as const;

const SUBCOMMAND_VERBS = new Set([
  'config',
  'service',
  'fleet',
  'enroll',
  'init',
  'events',
]);

const READ_OPERATIONS = new Set([
  'status',
  'nodes',
  'service status',
  'fleet show',
  'fleet check',
  'doctor',
  'config validate',
  'config inspect',
  'enroll status',
]);

const WRITE_OPERATIONS = new Set([
  'service install',
  'service settle',
  'service uninstall',
  'service migrate-folders',
  'fleet keygen',
  'fleet sign',
  'fleet publish',
  'fleet install',
  'fleet apply',
  'config update',
  'init node',
  'init broker',
  'events publish',
  'enroll plan',
  'enroll prepare',
  'enroll apply',
  'enroll detach',
  'connect',
]);

const MAX_CALL_COMMAND_NAME_LENGTH = 64;

function callTargetNode(argv: readonly string[]): string | undefined {
  const rest = argv.slice(1);
  const sep = rest.indexOf('--');
  const target = rest[0];
  if (sep < 0 || target === undefined || target.startsWith('--') || target.length === 0) {
    return undefined;
  }
  return target;
}

/**
 * First token after `--` without its directory path or any later arguments.
 *
 * Refuses env-assignment shapes (`NAME=value`), tokens containing whitespace, and overly long
 * tokens so secrets or inline scripts never reach the step file.
 */
function callCommandName(argv: readonly string[]): string | undefined {
  const rest = argv.slice(1);
  const sep = rest.indexOf('--');
  if (sep < 0) return undefined;
  const raw = rest[sep + 1];
  if (
    raw === undefined ||
    raw.length === 0 ||
    raw.length > MAX_CALL_COMMAND_NAME_LENGTH ||
    raw.includes('=') ||
    /\s/.test(raw)
  ) {
    return undefined;
  }
  const base = raw.split(/[\\/]/).at(-1);
  if (base === undefined || base.length === 0 || base === '.' || base === '..') {
    return undefined;
  }
  return base;
}

function resolveOperation(argv: readonly string[]): string {
  const cmd = argv[0];
  if (cmd === undefined || cmd.length === 0) return 'unknown';
  if (SUBCOMMAND_VERBS.has(cmd)) {
    const sub = argv[1];
    if (sub !== undefined && sub.length > 0 && !sub.startsWith('-')) {
      return `${cmd} ${sub}`;
    }
  }
  return cmd;
}

/** Build the `startCliStep` declaration for one invocation from its parsed argv. */
export function describeCliStep(argv: readonly string[]): CliStepOptions {
  const operation = resolveOperation(argv);
  const effect = READ_OPERATIONS.has(operation)
    ? 'read'
    : WRITE_OPERATIONS.has(operation)
      ? 'write'
      : undefined;

  if (operation === 'call') {
    const node = callTargetNode(argv);
    const command = callCommandName(argv);
    return {
      program: PROGRAM,
      operation,
      input: {
        ...(node === undefined ? {} : { node }),
        ...(command === undefined ? {} : { command }),
      },
      shown: CALL_SHOWN,
      schemas: DESCRIBED_CLI_STEPS.call.schemas,
    };
  }
  if (operation === 'status') {
    const brief = argv.includes('--brief');
    return {
      program: PROGRAM,
      operation,
      effect: 'read',
      shown: brief ? BRIEF_STATUS_SHOWN : STATUS_SHOWN,
      schemas: brief
        ? DESCRIBED_CLI_STEPS['status --brief'].schemas
        : DESCRIBED_CLI_STEPS.status.schemas,
    };
  }
  if (operation === 'nodes') {
    return {
      program: PROGRAM,
      operation,
      effect: 'read',
      shown: NODES_SHOWN,
      schemas: DESCRIBED_CLI_STEPS.nodes.schemas,
    };
  }
  if (operation === 'service status') {
    return {
      program: PROGRAM,
      operation,
      effect: 'read',
      shown: SERVICE_STATUS_SHOWN,
      schemas: DESCRIBED_CLI_STEPS['service status'].schemas,
    };
  }
  if (operation === 'fleet show') {
    return {
      program: PROGRAM,
      operation,
      effect: 'read',
      shown: FLEET_SHOW_SHOWN,
      schemas: DESCRIBED_CLI_STEPS['fleet show'].schemas,
    };
  }
  return {
    program: PROGRAM,
    operation,
    ...(effect === undefined ? {} : { effect }),
  };
}

const CLIENT_REFUSAL_CODES = new Set([
  'invalid-request',
  'permission',
  'limit',
  'capacity',
  'unsupported',
]);

function classifyClientError(
  error: WireClientError,
): Extract<CliStepOutcome, { state: 'refused' | 'failed' }> {
  const code = `CLIENT_${error.code.toUpperCase().replaceAll('-', '_')}`;
  return {
    state: CLIENT_REFUSAL_CODES.has(error.code) ? 'refused' : 'failed',
    code,
  };
}

function finishStep(
  step: ReturnType<typeof startCliStep>,
  outcome: CliStepOutcome,
): void {
  if (outcome.state === 'succeeded') step.succeed(outcome.output);
  else {
    // No reason is told: the message of an error may quote an argument that the step does not show.
    const { code, output } = outcome;
    if (outcome.state === 'refused') step.refuse({ code, output });
    else step.fail({ code, output });
  }
}

/**
 * Run one CLI command inside a single `startCliStep` lifecycle.
 *
 * Installs temporary `SIGINT`/`SIGTERM` handlers so an interrupted command records a terminal
 * `failed` line before re-raising the signal, unless the command itself owns the signal (for
 * example `service install` finishing an atomic move).
 */
export async function runWithCliStep(
  argv: readonly string[],
  run: (record: CliStepRecorder) => Promise<number>,
): Promise<number> {
  let recorded: CliStepOutcome | undefined;
  const record: CliStepRecorder = (outcome) => {
    recorded = outcome;
  };

  const handleSignal = (signal: 'SIGINT' | 'SIGTERM'): void => {
    // Commands that trap signals to finish an atomic move add their own listener; let them finish
    // and close the step normally instead of killing them mid-transaction.
    if (process.listenerCount(signal) > 1) return;
    step.fail({ code: signal === 'SIGINT' ? 'INTERRUPTED' : 'TERMINATED' });
    process.removeListener('SIGINT', onSigint);
    process.removeListener('SIGTERM', onSigterm);
    process.kill(process.pid, signal);
  };
  const onSigint = (): void => handleSignal('SIGINT');
  const onSigterm = (): void => handleSignal('SIGTERM');
  process.on('SIGINT', onSigint);
  process.on('SIGTERM', onSigterm);
  // Written only once the signals are heard: a reader that sees `running` may stop the command at
  // once, and a signal before the handlers would leave that line open for good.
  const step = startCliStep(describeCliStep(argv));

  try {
    const exitCode = await run(record);
    if (recorded !== undefined) {
      finishStep(step, recorded);
    } else if (exitCode === 0) {
      step.succeed();
    } else if (exitCode === 2) {
      step.refuse({ code: 'REFUSED' });
    } else {
      step.fail({ code: 'COMMAND_FAILED' });
    }
    return exitCode;
  } catch (error) {
    if (error instanceof CliExitError) {
      console.error(error.message);
      finishStep(step, { state: error.kind, code: error.code });
      return error.exitCode;
    }
    if (error instanceof WireClientError) {
      finishStep(step, classifyClientError(error));
      throw error;
    }
    step.fail({ code: 'UNEXPECTED_ERROR' });
    throw error;
  } finally {
    process.removeListener('SIGINT', onSigint);
    process.removeListener('SIGTERM', onSigterm);
  }
}
