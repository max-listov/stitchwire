import { z } from 'zod';

/**
 * Why a machine is not connected. Every call may be repeated as it is: what is done is found again and
 * the rest goes on. These say what has to change first, if anything.
 */
export const ConnectCodeSchema = z.enum([
  /** The call itself is wrong: two machines of one name, a profile no node accepts. */
  'invalid-request',
  /** The machine did not run the command. */
  'machine-unavailable',
  /** StitchWire is not there, or a version without this operation. */
  'not-installed',
  /** The machine belongs to another fleet, or is set up by hand. Nothing was changed there. */
  'foreign-fleet',
  /** The fleet is signed on a machine that was not named in the call, or did not answer. */
  'key-elsewhere',
  /** The machine is in this fleet under another name, or its name is taken by another installation. */
  'name-taken',
  /** The broker stands on a machine that was not named in the call, or did not answer. */
  'broker-machine-missing',
  /** The machine runs a newer version than the broker. */
  'broker-behind',
  /** No address of the broker answers from there: a firewall, or another network. */
  'broker-unreachable',
  /** The service did not start; the reason is in its own words. */
  'service-failed',
  /** It runs and one of the others did not answer it. */
  'not-answered',
  /** Another change of the same configuration goes on. */
  'busy',
  /** The caller stopped it. */
  'cancelled',
  /** The broker or the fleet of this call did not come up, so this machine was not touched. */
  'not-attempted',
  'failed',
]);
export type ConnectCode = z.infer<typeof ConnectCodeSchema>;

export const ConnectFailureSchema = z.strictObject({
  code: ConnectCodeSchema,
  /** One sentence for a person. It carries no token and no key. */
  reason: z.string().min(1).max(1024),
});
export type ConnectFailure = z.infer<typeof ConnectFailureSchema>;
