/** `stitchwire device` as a person runs it: a process of its own against a running agent. */

import { afterAll, beforeAll, expect, test } from 'bun:test';
import { join } from 'node:path';
import { deviceStand, phone, readPairing } from './device-stand.ts';

const MAIN = join(import.meta.dir, '../packages/runtime/src/cli/main.ts');
let stand: Awaited<ReturnType<typeof deviceStand>>;
beforeAll(async () => {
  stand = await deviceStand();
});
afterAll(() => stand?.stop());

async function cli(...argv: string[]) {
  const child = Bun.spawn([process.execPath, MAIN, 'device', ...argv], {
    env: { ...process.env, STITCHWIRE_AGENT_SOCKET: stand.desk.socketPath },
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  return { stdout, stderr, code };
}

test('a phone is invited, listed and put out from the terminal', async () => {
  const url = `http://127.0.0.1:${stand.port}`;
  const drawn = await cli('invite', '--url', url);
  expect(drawn.code).toBe(0);
  expect(drawn.stdout).toMatch(/[▀▄█]/);
  expect(drawn.stdout).not.toContain('stitchwire-pair:');

  const invited = await cli('invite', '--url', url, '--json');
  const pairing = readPairing(JSON.parse(invited.stdout).link);
  const pocket = await phone(stand.port, pairing, 'phone-key'.padEnd(43, 'k'));
  try {
    expect(pocket.welcomed).toBe(true);
    const listed = await cli('list');
    expect(listed.stdout).toContain(`${pairing.device}  connected  Pocket`);
    expect(await cli('revoke', pairing.device)).toMatchObject({ code: 0 });
    expect((await cli('list')).stdout).toBe('no device may call this machine\n');
    expect(await cli('revoke', pairing.device)).toMatchObject({ code: 1 });
  } finally {
    pocket.close();
  }
});

test('an invitation no phone could use is refused with the reason', async () => {
  const refused = await cli('invite');
  expect(refused.code).toBe(1);
  expect(refused.stdout).toContain('unreachable');
  expect(await cli('revoke')).toMatchObject({ code: 1 });
});
