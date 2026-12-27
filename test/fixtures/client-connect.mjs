import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { ConnectCodeSchema, connectMachines } from '@stitchwire/client/connect';
import { runtime } from './_door.mjs';

/** A machine of the person: a shell with a home of its own, where StitchWire was never installed. */
const shell = ({ script, signal, onOutput }) =>
  new Promise((resolve, reject) => {
    const child = spawn('bash', ['-s'], { signal, env: { HOME: '/nonexistent' } });
    child.stdout.on('data', (chunk) => onOutput(chunk, 'stdout'));
    child.stderr.on('data', (chunk) => onOutput(chunk, 'stderr'));
    child.on('error', reject);
    child.on('close', (code) => resolve({ exitCode: code ?? 1 }));
    child.stdin.end(script);
  });
const gone = () => Promise.reject(new Error('no route to the machine'));

const events = [];
const outcome = await connectMachines({
  here: { name: 'laptop', run: shell },
  others: [{ name: 'server', addresses: ['192.0.2.1'], run: gone }],
  onEvent: (event) => events.push(event),
});
assert.equal(outcome.status, 'incomplete');
assert.equal(outcome.broker, null);
const codes = outcome.machines.map(({ name, failure }) => [name, failure?.code]);
assert.deepEqual(codes, [
  ['laptop', 'not-installed'],
  ['server', 'machine-unavailable'],
]);
for (const [, code] of codes) ConnectCodeSchema.parse(code);
assert.ok(events.some(({ step, state }) => step === 'look' && state === 'failed'));
console.log(JSON.stringify({ packedConnect: codes, runtime }));
