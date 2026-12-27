import { describe, expect, test } from 'bun:test';
import type { ConnectStanding } from '../packages/contracts/src/connect/step.ts';
import { Refused } from '../packages/local-client/src/connect/ask.ts';
import { choose, type Looked } from '../packages/local-client/src/connect/choose.ts';

type As = { platform?: 'darwin' | 'linux'; version?: string; standing?: ConnectStanding };
const looked = (
  name: string,
  { platform = 'linux', version = '1.0.0', standing }: As = {},
): Looked => ({
  machine: { name, run: () => Promise.reject(new Error('nobody is asked here')) },
  look: { step: 'look', version, platform, standing: standing ?? { state: 'free' } },
});
const member = (
  publicKey: string,
  broker: string | null,
  keepsKey = false,
): ConnectStanding => ({
  ...{ state: 'member', name: null, publicKey, keepsKey, broker },
});

/** The choice in words: who signs and holds the broker, or why nobody, and who is refused. */
function chosen(all: [Looked, ...Looked[]]) {
  const { refused, roles } = choose(all, all[0].machine);
  return {
    roles:
      roles instanceof Refused
        ? roles.failure.code
        : [roles.signer.machine.name, roles.host.machine.name],
    refused: Object.fromEntries(
      [...refused].map(([{ name }, { failure }]) => [name, failure.code]),
    ),
  };
}

describe('who signs the fleet and who holds the broker', () => {
  test('a new fleet is signed here, and its broker stands on the machine that does not sleep', () => {
    const mac = looked('mac', { platform: 'darwin' });
    const second = looked('second', { platform: 'darwin' });
    expect(chosen([mac, second, looked('server')]).roles).toEqual(['mac', 'server']);
    expect(chosen([mac, second]).roles).toEqual(['mac', 'second']);
    expect(chosen([mac]).roles).toBe('not-attempted');
  });

  test('a fleet that exists goes on where its key and its broker are', () => {
    const [signer, broker] = [member('one', 'server', true), member('one', 'server')];
    const mac = looked('mac', { standing: signer });
    const server = looked('server', { standing: broker });
    const added = looked('added');
    expect(chosen([mac, server, added]).roles).toEqual(['mac', 'server']);
    // From the third machine too, when the one with the key is named.
    expect(chosen([added, mac, server]).roles).toEqual(['mac', 'server']);
    expect(chosen([mac, added]).roles).toBe('broker-machine-missing');
    // An interrupted first call left a key and no broker.
    const begun = looked('mac', { standing: member('one', null, true) });
    expect(chosen([begun, added]).roles).toEqual(['mac', 'added']);
  });

  test('without the key a member is not taken into a second fleet', () => {
    const server = looked('server', { standing: member('one', 'server') });
    expect(chosen([server, looked('added')])).toEqual({
      roles: 'key-elsewhere',
      refused: {},
    });
    expect(chosen([looked('mac'), server, looked('added')])).toEqual({
      roles: ['mac', 'added'],
      refused: { server: 'key-elsewhere' },
    });
  });

  test('a machine of somebody else, or of another fleet, stays out', () => {
    const mac = looked('mac', { standing: member('one', 'server', true) });
    const server = looked('server', { standing: member('one', 'server') });
    const other = looked('other', { standing: member('two', 'other', true) });
    const byHand = looked('by-hand', {
      standing: { state: 'foreign', reason: 'by hand' },
    });
    expect(chosen([mac, server, other, byHand])).toEqual({
      roles: ['mac', 'server'],
      refused: { other: 'foreign-fleet', 'by-hand': 'foreign-fleet' },
    });
    expect(chosen([byHand, server]).roles).toBe('not-attempted');
  });

  test('no machine runs ahead of the broker', () => {
    const old = looked('server', { version: '1.0.0' });
    const added = looked('added', { version: '1.1.0' });
    expect(chosen([looked('mac'), old, added])).toEqual({
      roles: ['mac', 'server'],
      refused: { added: 'broker-behind' },
    });
    expect(chosen([looked('mac', { version: '1.1.0' }), old]).roles).toBe(
      'not-attempted',
    );
    // A build of the same release is not ahead of it.
    expect(chosen([looked('mac', { version: '1.0.0+dev.2' }), old]).refused).toEqual({});
  });
});
