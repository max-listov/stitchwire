import type { ConnectCode } from '../../../contracts/src/connect/refusal.ts';
import { compareVersions } from '../../../contracts/src/protocol/release.ts';
import { type Answer, type ConnectMachine, Refused } from './ask.ts';

export type Looked = { machine: ConnectMachine; look: Answer<'look'> };

export type Choice = {
  /** Machines that cannot come along, each with its reason. */
  refused: Map<ConnectMachine, Refused>;
  /** Which machine signs and which one holds the broker; or why nobody can be connected. */
  roles: { signer: Looked; host: Looked } | Refused;
};

const FOREIGN = 'It is connected to other machines already, in another fleet.';
const KEYLESS =
  'It is in a fleet that was made on another machine. That one has to be in the call too, and answer.';

/** Who does what, from how the machines stand. It asks nobody and changes nothing. */
export function choose(looked: readonly Looked[], here: ConnectMachine): Choice {
  const refused = new Map<ConnectMachine, Refused>();
  const nobody = (code: ConnectCode, reason: string): Choice => ({
    refused,
    roles: new Refused(code, reason),
  });
  const standing = ({ look }: Looked) => look.standing;
  const memberOf = (entry: Looked) => {
    const found = standing(entry);
    return found.state === 'member' ? found : null;
  };

  const usable = looked.filter((entry) => {
    const found = standing(entry);
    if (found.state !== 'foreign') return true;
    refused.set(entry.machine, new Refused('foreign-fleet', found.reason));
    return false;
  });
  const own = usable.find(({ machine }) => machine === here);
  if (own === undefined) return nobody('not-attempted', 'It waits for this machine.');

  // The fleet goes on where its key is. Only when no machine is in one, a new one begins here.
  const signers = usable.filter((entry) => memberOf(entry)?.keepsKey);
  const signer = signers.find((entry) => entry === own) ?? signers[0] ?? own;
  const publicKey = memberOf(signer)?.publicKey;
  if (signers.length === 0 && memberOf(own) !== null)
    return nobody('key-elsewhere', KEYLESS);
  const members = usable.filter((entry) => {
    const member = memberOf(entry);
    if (member === null || member.publicKey === publicKey) return true;
    refused.set(
      entry.machine,
      signers.length === 0
        ? new Refused('key-elsewhere', KEYLESS)
        : new Refused('foreign-fleet', FOREIGN),
    );
    return false;
  });

  const known = members
    .map((entry) => memberOf(entry)?.broker)
    .find((name) => name != null);
  // A new broker stands on a machine this one reached already, so the way to it is proven; one with Linux
  // rather than a Mac, because it is the one that does not sleep.
  const candidates = members.filter((entry) => entry !== own);
  const host =
    known === undefined
      ? (candidates.find(({ look }) => look.platform === 'linux') ?? candidates[0])
      : members.find(({ machine }) => machine.name === known);
  if (host === undefined)
    return known === undefined
      ? nobody('not-attempted', 'There is no other machine to connect it to.')
      : nobody(
          'broker-machine-missing',
          `The broker of this fleet stands on ${known}. That machine has to be in the call too, and answer.`,
        );
  for (const { machine, look } of members)
    if (compareVersions(look.version, host.look.version) > 0)
      refused.set(
        machine,
        new Refused(
          'broker-behind',
          `It runs ${look.version} and the broker on ${host.machine.name} only ${host.look.version}. Update that one first.`,
        ),
      );
  if (refused.has(signer.machine))
    return nobody('not-attempted', `It waits for ${signer.machine.name}.`);
  return { refused, roles: { signer, host } };
}
