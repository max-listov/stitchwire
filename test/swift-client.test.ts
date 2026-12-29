/**
 * The Swift client of `swift/` against a real broker and two machines: this file owns the broker and
 * tells a small Swift program what to do. It runs where Apple's compiler is; elsewhere it is skipped,
 * because the client uses the system's networking and Keychain.
 */

import { afterAll, beforeAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startDeviceExample } from '../examples/device/run.ts';
import { DEVICE_PAIRING_LINK_PREFIX } from '../packages/contracts/src/device/contracts.ts';
import { deviceStand, LONG_TEXT, readPairingLink } from './device-stand.ts';
import { freePort, until } from './support.ts';

const PACKAGE = join(import.meta.dir, '../swift');
const hasSwift = process.platform === 'darwin' && Bun.which('swift') !== null;
// A client that hangs is a failure, and nothing here takes long but the first build.
setDefaultTimeout(30_000);

type Line = Record<string, unknown>;

/** A running Swift client; `ask` gives the answer to one command. */
function drive(binary: string, vault: string) {
  const child = Bun.spawn([binary, vault], {
    stdin: 'pipe',
    stdout: 'pipe',
    stderr: 'inherit',
  });
  const answers = new Map<unknown, (line: Line) => void>();
  const states: unknown[] = [];
  let last = 0;
  void (async () => {
    let rest = '';
    for await (const bytes of child.stdout.pipeThrough(new TextDecoderStream())) {
      const lines = (rest + bytes).split('\n');
      rest = lines.pop() ?? '';
      for (const line of lines.map((text): Line => JSON.parse(text))) {
        if ('state' in line) states.push(line.state);
        answers.get(line.id)?.(line);
      }
    }
  })();
  return {
    states,
    begin(command: Line): { id: number; answer: Promise<Line> } {
      last += 1;
      const id = last;
      const answer = new Promise<Line>((resolve) => answers.set(id, resolve));
      child.stdin.write(`${JSON.stringify({ id, ...command })}\n`);
      child.stdin.flush();
      return { id, answer };
    },
    ask(command: Line): Promise<Line> {
      return this.begin(command).answer;
    },
    async stop() {
      child.kill();
      await child.exited;
    },
  };
}

describe.skipIf(!hasSwift)('the Swift client', () => {
  let stand: Awaited<ReturnType<typeof deviceStand>>;
  let binary: string;
  let client: ReturnType<typeof drive>;
  let named: string;
  const vault = mkdtempSync(join(tmpdir(), 'wire-vault-'));
  const board = { node: 'desk', service: 'owner.board' };
  const remote = { node: 'rack', service: 'owner.remote' };

  beforeAll(async () => {
    const build = Bun.spawn(['swift', 'build', '--product', 'WireDriver'], {
      cwd: PACKAGE,
      stdout: 'pipe',
      stderr: 'inherit',
    });
    const said = await new Response(build.stdout).text();
    if ((await build.exited) !== 0) throw new Error(said);
    const shown = Bun.spawnSync(['swift', 'build', '--show-bin-path'], { cwd: PACKAGE });
    binary = join(shown.stdout.toString().trim(), 'WireDriver');
    stand = await deviceStand({ tls: true });
    client = drive(binary, vault);
    const { link } = await stand.invite(['desk', 'rack']);
    named = readPairingLink(link).brokers[0]?.device ?? '';
    expect(await client.ask({ do: 'pair', link })).toMatchObject({
      nodes: ['desk', 'rack'],
      device: named,
    });
    // The first build compiles the zstd decoder and the whole package.
  }, 180_000);
  afterAll(async () => {
    await client?.stop();
    await stand?.stop();
    rmSync(vault, { recursive: true, force: true });
  });

  test('it reads a compressed answer and the refusal of a service', async () => {
    expect(await client.ask({ do: 'call', ...board, operation: 'text' })).toMatchObject({
      status: 200,
      body: JSON.stringify({ text: LONG_TEXT }),
    });
    expect(
      await client.ask({
        do: 'call',
        ...board,
        operation: 'echo',
        payload: '{"é":"\\u0000 \u{1f4f1}"}',
      }),
    ).toMatchObject({ status: 200, body: '{"echoed":{"é":"\\u0000 \u{1f4f1}"}}' });
    expect(await client.ask({ do: 'call', ...board, operation: 'refuse' })).toMatchObject(
      {
        status: 409,
        body: '{"code":"CLOSED","message":"closed today"}',
      },
    );
    // Too much is told apart from damaged: an application then asks for less.
    expect(
      (await client.ask({ do: 'call', ...board, operation: 'flood' })).error,
    ).toStartWith('answerTooLarge');
    const refused = client.begin({ do: 'open', ...board, operation: 'closed' });
    expect(await refused.answer).toMatchObject({ status: 409 });
    expect(await client.ask({ do: 'next', stream: refused.id })).toMatchObject({
      piece: '{"code":"CLOSED","message":"closed today"}',
    });
    expect(await client.ask({ do: 'next', stream: refused.id })).toMatchObject({
      ended: true,
    });
  });

  test('it knows the name a service sees it by', async () => {
    expect(named).toStartWith('device-');
    for (const machine of [board, remote]) {
      expect(
        await client.ask({ do: 'call', ...machine, operation: 'text' }),
      ).toMatchObject({ status: 200 });
      expect(stand.calls.at(-1)).toMatchObject({ caller: named, device: true });
    }
  });

  test('it is told what is closed to it', async () => {
    for (const closed of [
      { node: 'desk', service: 'owner.secret', operation: 'text' },
      { node: 'desk', service: 'owner.board', operation: 'erase' },
      { node: 'nowhere', service: 'owner.board', operation: 'text' },
    ])
      for (const how of ['call', 'open'])
        expect((await client.ask({ do: how, ...closed })).error).toStartWith('denied');
  });

  test('it enters only at the broker whose certificate the link names, or a plain one', async () => {
    const elsewhere = mkdtempSync(join(tmpdir(), 'wire-vault-'));
    const other = drive(binary, elsewhere);
    const plain = await deviceStand();
    try {
      const { link } = await stand.invite();
      const said = readPairingLink(link);
      const forged = said.brokers.map((broker) => ({
        ...broker,
        certificateSha256: 'a'.repeat(64),
      }));
      const lying = `${DEVICE_PAIRING_LINK_PREFIX}${Buffer.from(
        JSON.stringify({ ...said, brokers: forged }),
      ).toString('base64url')}`;
      expect(await other.ask({ do: 'pair', link: lying })).toMatchObject({
        error: 'cannotConnectToHost',
      });
      // The code was not spent on the way: the true link of the same invitation works.
      expect(await other.ask({ do: 'pair', link })).toMatchObject({ nodes: ['desk'] });
      expect(
        await other.ask({ do: 'pair', link: (await plain.invite()).link }),
      ).toMatchObject({ nodes: ['desk'] });
      expect((await other.ask({ do: 'pair', link: 'https://example.com' })).error).toBe(
        'notAPairingLink',
      );
    } finally {
      await other.stop();
      await plain.stop();
      rmSync(elsewhere, { recursive: true, force: true });
    }
  });

  test('releasing a stream unread ends it at the owner', async () => {
    const feed = client.begin({ do: 'open', ...board, operation: 'ticks' });
    expect(await feed.answer).toMatchObject({ status: 200 });
    const seen = stand.calls.at(-1);
    expect(await client.ask({ do: 'next', stream: feed.id })).toMatchObject({
      piece: '{"tick":0}\n',
    });
    expect(seen?.signal.aborted).toBe(false);
    await client.ask({ do: 'release', stream: feed.id });
    expect(await until(() => seen?.signal.aborted === true)).toBe(true);
  });

  test('it comes back by itself after the broker restarts, and says that a stream broke', async () => {
    const feed = client.begin({ do: 'open', ...board, operation: 'ticks' });
    await feed.answer;
    client.states.length = 0;
    await stand.restartBroker();
    let last: Line = {};
    while (last.error === undefined)
      last = await client.ask({ do: 'next', stream: feed.id });
    expect(last.error).toBe('networkConnectionLost');
    expect(await until(() => client.states.at(-1) === 'connected')).toBe(true);
    expect(await client.ask({ do: 'call', ...board, operation: 'text' })).toMatchObject({
      status: 200,
    });
  });

  test('it enters the example, which needs nothing but a checkout', async () => {
    const elsewhere = mkdtempSync(join(tmpdir(), 'wire-vault-'));
    const port = freePort();
    const example = await startDeviceExample({
      host: '127.0.0.1',
      port,
      url: `https://127.0.0.1:${port}`,
    });
    const visitor = drive(binary, elsewhere);
    try {
      const invited = await example.invite();
      if (invited.status !== 'invited') throw new Error(JSON.stringify(invited));
      await visitor.ask({ do: 'pair', link: invited.link });
      const clock = { node: 'desk', service: 'example.clock' };
      expect(await visitor.ask({ do: 'call', ...clock, operation: 'now' })).toMatchObject(
        {
          status: 200,
          body: expect.stringContaining('"now"'),
        },
      );
      const ticks = visitor.begin({ do: 'open', ...clock, operation: 'ticks' });
      expect(await ticks.answer).toMatchObject({ status: 200 });
      expect((await visitor.ask({ do: 'next', stream: ticks.id })).piece).toContain(
        '"now"',
      );
    } finally {
      await visitor.stop();
      await example.stop();
      rmSync(elsewhere, { recursive: true, force: true });
    }
  });

  test('a new launch enters with the key it kept', async () => {
    await client.stop();
    client = drive(binary, vault);
    expect(await client.ask({ do: 'restore' })).toMatchObject({
      device: named,
      nodes: ['desk', 'rack'],
    });
    // Asked at once, before the connection is made: the call waits for it.
    expect(await client.ask({ do: 'call', ...board, operation: 'text' })).toMatchObject({
      status: 200,
    });
  });

  test('a machine that is off fails alone, and the other one revokes', async () => {
    await stand.desk.stop();
    for (const how of ['call', 'open'])
      expect(await client.ask({ do: how, ...board, operation: 'text' })).toMatchObject({
        error: 'cannotConnectToHost',
      });
    const feed = client.begin({ do: 'open', ...remote, operation: 'ticks' });
    expect(await feed.answer).toMatchObject({ status: 200 });
    const device = stand.calls.at(-1)?.caller ?? '';
    expect(await stand.rackWire.devices.revoke({ device })).toMatchObject({
      status: 'revoked',
    });
    expect(
      await until(
        () =>
          client.states.at(-1) ===
          'turnedAway(StitchWire.WireError.TurnedAway.unknownDevice)',
      ),
    ).toBe(true);
    expect((await client.ask({ do: 'call', ...remote, operation: 'text' })).error).toBe(
      'turnedAway(StitchWire.WireError.TurnedAway.unknownDevice)',
    );
  });
});
