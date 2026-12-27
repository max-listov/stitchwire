import { ExclusiveLockError } from 'stitchkit/files';
import type {
  ConnectCode,
  ConnectFailure,
} from '../../../contracts/src/connect/refusal.ts';

/** A step that cannot go on, with the sentence a person reads. */
export class ConnectRefusal extends Error {
  constructor(
    readonly code: ConnectCode,
    reason: string,
    options?: ErrorOptions,
  ) {
    super(reason, options);
  }
}

export function connectFailure(error: unknown): ConnectFailure {
  if (error instanceof ExclusiveLockError)
    return { code: 'busy', reason: 'Another change of its configuration goes on.' };
  const code = error instanceof ConnectRefusal ? error.code : 'failed';
  const text = error instanceof Error ? error.message : String(error);
  return { code, reason: text.slice(0, 1024) || 'It failed without a reason.' };
}
