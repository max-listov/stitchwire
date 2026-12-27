/**
 * Lightweight outcome reporting shared by CLI commands without pulling `stitchkit/cli` into
 * individual command modules.
 */

import type { Failure, Refusal } from '../../../contracts/src/protocol/failure.ts';

export type CliStepOutcome =
  | { readonly state: 'succeeded'; readonly output?: unknown }
  | { readonly state: 'refused'; readonly code: string; readonly output?: unknown }
  | { readonly state: 'failed'; readonly code: string; readonly output?: unknown };

export type CliStepRecorder = (outcome: CliStepOutcome) => void;

/** Classify a StitchWire protocol failure frame into a step refusal vs failure with a code. */
export function classifyWireFailure(frame: {
  failure: Failure;
  refusal?: Refusal;
}): Extract<CliStepOutcome, { state: 'refused' | 'failed' }> {
  const refusal = frame.refusal ?? 'none';
  if (frame.failure === 'denied' || frame.failure === 'rejected') {
    const prefix = frame.failure === 'denied' ? 'DENIED' : 'REJECTED';
    return {
      state: 'refused',
      code: refusal === 'none' ? prefix : `${prefix}_${refusal.toUpperCase()}`,
    };
  }
  switch (frame.failure) {
    case 'offline':
      return { state: 'failed', code: 'OFFLINE' };
    case 'timeout':
      return { state: 'failed', code: 'TIMEOUT' };
    case 'exec':
      return { state: 'failed', code: 'EXEC_FAILED' };
    case 'transport':
      return { state: 'failed', code: 'TRANSPORT_FAILED' };
    case 'cancelled':
      return { state: 'failed', code: 'CANCELLED' };
    case 'none':
      return { state: 'failed', code: 'COMMAND_FAILED' };
  }
}
