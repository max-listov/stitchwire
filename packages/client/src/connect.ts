/**
 * Connects the machines of one person with one call, for an installer or an application that already
 * reaches them. No domain, certificate or file has to be prepared; see `connectMachines`.
 *
 * The list is the public surface: the steps between the machines stay internal, because both ends of
 * them are StitchWire.
 */

export {
  type ConnectAccess,
  ConnectAccessSchema,
} from '../../contracts/src/connect/access.ts';
export {
  type ConnectCode,
  ConnectCodeSchema,
  type ConnectFailure,
} from '../../contracts/src/connect/refusal.ts';
export type { ConnectRuntime, ConnectStep } from '../../contracts/src/connect/step.ts';
export type { ConnectMachine } from '../../local-client/src/connect/ask.ts';
export {
  type ConnectEvent,
  type ConnectedMachine,
  type ConnectOptions,
  type ConnectOutcome,
  connectMachines,
} from '../../local-client/src/connect/machines.ts';
