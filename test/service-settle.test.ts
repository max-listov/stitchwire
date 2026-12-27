import { describe, expect, test } from 'bun:test';
import type { Half, HalfRole } from '../packages/runtime/src/service/half.ts';
import { settle } from '../packages/runtime/src/service/settle.ts';

/** A machine whose services are `standing`, and everything that was changed on it. */
function machine(aboveCeiling: () => Promise<string | null> = async () => null) {
  const installed: string[] = [];
  const said: string[] = [];
  const half = (
    role: HalfRole,
    is: { runs: string | null; isCurrent?: boolean; fails?: string; inside?: boolean },
  ): Half => ({
    ...{ name: `wire-${role}`, role },
    program: '/nowhere/stitchwire',
    read: async () => {
      if (is.runs === null) throw new Error('nobody answers');
      return { version: is.runs, connected: true };
    },
    isCurrent: async () => is.isCurrent ?? true,
    install: async ({ keepStopped = false } = {}) => {
      if (is.fails) throw new Error(is.fails);
      if (keepStopped) {
        if (is.isCurrent ?? true) return { action: 'unchanged', pid: null };
        installed.push(`wire-${role}, stopped`);
        return { action: 'updated', pid: null };
      }
      installed.push(`wire-${role}`);
      return { action: 'updated', pid: 1 };
    },
    owns: async () => is.inside ?? false,
    uninstall: async () => false,
    status: async () => {
      throw new Error('settling asks the service itself');
    },
  });
  return {
    ...{ installed, said, half },
    settle: (...standing: Parameters<typeof settle>[0]) =>
      settle(standing, {
        ...{ version: '2.0.0', aboveCeiling },
        say: (line) => said.push(line),
      }),
  };
}

describe('the services after an installer has replaced the program', () => {
  test('each that is to run follows it, in the order given', async () => {
    const m = machine();
    await m.settle(
      { half: m.half('broker', { runs: '1.0.0' }), isWanted: true },
      { half: m.half('agent', { runs: null }), isWanted: true },
    );
    expect(m.installed).toEqual(['wire-broker', 'wire-agent']);
    expect(m.said).toEqual(['wire-broker runs 2.0.0', 'wire-agent runs 2.0.0']);
  });

  test('another build of the same version counts as another one', async () => {
    const m = machine();
    const half = m.half('agent', { runs: '2.0.0', isCurrent: false });
    await m.settle({ half, isWanted: true });
    expect(m.installed).toEqual(['wire-agent']);
  });

  test('a repeat changes nothing and asks no broker, and a stopped service stays stopped', async () => {
    const m = machine(async () => {
      throw new Error('no broker is asked');
    });
    await m.settle(
      { half: m.half('broker', { runs: '2.0.0' }), isWanted: true },
      { half: m.half('agent', { runs: null }), isWanted: false },
    );
    expect([m.installed, m.said]).toEqual([[], []]);
  });

  test('one that its owner stopped follows it without a start, and no broker is asked', async () => {
    const m = machine(async () => {
      throw new Error('no broker is asked');
    });
    await m.settle(
      { half: m.half('broker', { runs: '1.0.0' }), isWanted: true },
      { half: m.half('agent', { runs: null, isCurrent: false }), isWanted: false },
    );
    expect(m.installed).toEqual(['wire-broker', 'wire-agent, stopped']);
    expect(m.said).toEqual([
      'wire-broker runs 2.0.0',
      'wire-agent is 2.0.0 and stays stopped',
    ]);
  });

  test('a node above its brokers is refused before the first change', async () => {
    const m = machine(async () => 'broker primary runs 1.0.0');
    const agent = m.half('agent', { runs: '1.0.0' });
    await expect(m.settle({ half: agent, isWanted: true })).rejects.toThrow(
      '2.0.0 may not run here: broker primary runs 1.0.0',
    );
    expect(m.installed).toEqual([]);
  });

  test('a command inside a service it would restart is refused before the first change', async () => {
    const m = machine();
    await expect(
      m.settle(
        { half: m.half('broker', { runs: '1.0.0' }), isWanted: true },
        { half: m.half('agent', { runs: '1.0.0', inside: true }), isWanted: true },
      ),
    ).rejects.toThrow('runs inside wire-agent');
    expect(m.installed).toEqual([]);
  });

  test('a service that does not start is a failure in its own words', async () => {
    const m = machine();
    await expect(
      m.settle(
        { half: m.half('broker', { runs: '1.0.0' }), isWanted: true },
        { half: m.half('agent', { runs: '1.0.0', fails: 'no answer' }), isWanted: true },
      ),
    ).rejects.toThrow('no answer');
    expect(m.said).toEqual(['wire-broker runs 2.0.0']);
  });
});
