/**
 * The wire, end to end, in one process: a real broker, two real agents, real child processes.
 *
 * Everything asserted here is a property the fleet depends on and cannot check by inspection —
 * that a refusal is a refusal and not a zero exit, that an allowlist is enforced on the RECEIVING
 * side, and that a missing peer fails fast instead of hanging until someone's deadline.
 */

import { afterAll, beforeAll, expect, test } from 'bun:test';
import { existsSync, readFileSync, rmSync, unlinkSync } from 'node:fs';
import { dirname } from 'node:path';
import { DiagnosticJournalFrameSchema } from 'stitchkit/application';
import { LocalStatusSchema } from '../packages/contracts/src/door/status.ts';
import { CommandProfileSchema } from '../packages/contracts/src/node/profiles.ts';
import {
  type AuditEvent,
  AuditRecordSchema,
} from '../packages/runtime/src/broker/audit-schema.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { Agent } from '../packages/runtime/src/node/agent-contract.ts';
import { childEnv } from '../packages/runtime/src/node/exec.ts';
import { createAgent } from '../packages/runtime/src/node/multi-home-agent.ts';
import { instanceOf } from './narrow.ts';
import { brokerConfig, freePort, until, waitConnected } from './support.ts';
import { temporaryFile } from './temporary.ts';

const PORT = freePort();
const TOKEN_A = 'a'.repeat(40);
const TOKEN_B = 'b'.repeat(40);
const auditPath = temporaryFile('wire-audit.jsonl');

/** Read complete physical journal lines and decode each broker audit record via its frame schema. */
function readAuditEvents(path: string): AuditEvent[] {
  if (!existsSync(path)) return [];
  const text = readFileSync(path, 'utf8');
  return text
    .slice(0, text.lastIndexOf('\n') + 1)
    .split('\n')
    .filter(Boolean)
    .map((line) =>
      AuditRecordSchema.parse(DiagnosticJournalFrameSchema.parse(JSON.parse(line)).event),
    );
}

let broker: Awaited<ReturnType<typeof startBroker>>;
let alpha: Agent; // caller, and callable
let bravo: Agent; // executor

beforeAll(async () => {
  broker = await startBroker(
    brokerConfig(
      { alpha: TOKEN_A, bravo: TOKEN_B, ghost: 'never-connects-'.padEnd(40, 'x') },
      {
        port: PORT,
        auditPath,
        // bravo is deliberately absent: default-deny must be observable
        capabilities: { alpha: [{ operation: 'peer', targets: ['*'] }] },
        commandGrants: [
          { caller: 'alpha', targets: ['bravo'], command: 'rm' },
          { caller: 'alpha', targets: ['*'], command: 'cat' },
          { caller: 'alpha', targets: ['*'], command: 'echo' },
          { caller: 'alpha', targets: ['*'], command: 'probe' },
          { caller: 'alpha', targets: ['*'], command: 'sleeper' },
        ],
      },
    ),
  );

  const lane = (token: string) => ({
    brokers: [{ id: 'primary', url: `http://127.0.0.1:${PORT}`, token }],
    defaultTimeoutMs: 10_000,
  });
  alpha = createAgent(
    NodeConfigSchema.parse({ ...lane(TOKEN_A), nodeId: 'alpha', allow: {} }),
  );
  bravo = createAgent(
    NodeConfigSchema.parse({
      ...lane(TOKEN_B),
      nodeId: 'bravo',
      allow: {
        echo: {
          bin: '/bin/echo',
          callerArgs: { mode: 'append', maxCount: 64, maxBytes: 65536 },
          stdin: { mode: 'text', maxBytes: 1048576 },
          env: { inherit: ['HOME', 'LANG', 'LC_ALL', 'PATH', 'TERM', 'TMPDIR'] },
          timeoutMs: 900_000,
          concurrency: 128,
        },
        cat: {
          bin: '/bin/cat',
          callerArgs: { mode: 'append', maxCount: 64, maxBytes: 65536 },
          stdin: { mode: 'text', maxBytes: 1048576 },
          env: { inherit: ['HOME', 'LANG', 'LC_ALL', 'PATH', 'TERM', 'TMPDIR'] },
          timeoutMs: 900_000,
          concurrency: 128,
        },
        sleeper: {
          bin: '/bin/sleep',
          callerArgs: { mode: 'append', maxCount: 64, maxBytes: 65536 },
          stdin: { mode: 'text', maxBytes: 1048576 },
          env: { inherit: ['HOME', 'LANG', 'LC_ALL', 'PATH', 'TERM', 'TMPDIR'] },
          timeoutMs: 900_000,
          concurrency: 128,
        },
      },
    }),
  );
  await waitConnected(alpha, bravo);
});

afterAll(async () => {
  await alpha?.stop();
  await bravo?.stop();
  await broker?.stop();
  rmSync(auditPath, { force: true });
});

test('a call crosses the broker and returns the command’s own output and exit code', async () => {
  const r = await alpha.call({
    to: 'bravo',
    argv: ['echo', 'across the wire'],
    stdin: null,
  });
  expect(r.failure).toBe('none');
  expect(r.code).toBe(0);
  expect(r.stdout).toBe('across the wire\n');
});

test('stdin travels with the call instead of through argv', async () => {
  const body = 'line one\nline "two"; $HOME\n';
  const r = await alpha.call({ to: 'bravo', argv: ['cat'], stdin: body });
  expect(r.failure).toBe('none');
  expect(r.stdout).toBe(body);
});

test('a non-zero exit is the command’s verdict, not a transport failure', async () => {
  const r = await alpha.call({
    to: 'bravo',
    argv: ['cat', '/no/such/file'],
    stdin: null,
  });
  expect(r.failure).toBe('none'); // the call itself worked perfectly
  expect(r.code).not.toBe(0);
  expect(r.stderr).toContain('/no/such/file');
});

test('the receiving node refuses anything outside its own allowlist', async () => {
  // Granted at the BROKER on purpose. The broker's per-command table and the node's allowlist are
  // two independent authorities, and this test is about the second: a node refuses what it never
  // declared, even when the router was told the caller may ask for it. ADR 0002 is why — the
  // machine bearing the consequence keeps the final gate.
  const r = await alpha.call({ to: 'bravo', argv: ['rm', '-rf', '/'], stdin: null });
  expect(r.failure).toBe('denied');
  expect(r.detail).toContain('allowlist');
  expect(r.stdout).toBe('');
});

test('policy is default-deny: a node with no ACL entry reaches nobody', async () => {
  const r = await bravo.call({ to: 'alpha', argv: ['echo', 'nope'], stdin: null });
  expect(r.failure).toBe('denied');
  expect(r.detail).toContain('bravo → alpha');
});

test('a registered but absent node fails immediately, not at the deadline', async () => {
  // `timeoutMs` exceeds the 30-second suite hang ceiling, so waiting for the call deadline cannot pass;
  // immediate offline refusal before dispatch is proven by the returned classification and broker audit.
  const r = await alpha.call({
    to: 'ghost',
    argv: ['echo', 'hi'],
    stdin: null,
    timeoutMs: 60_000,
  });
  // A pause after observing the answer must not alter the verdict: no wall-clock duration is asserted.
  await Bun.sleep(20);
  expect(r).toMatchObject({
    from: 'broker',
    failure: 'offline',
    refusal: 'none',
    transportCause: 'target-offline',
  });

  const hasOfflineRefusal = (id: string): boolean =>
    readAuditEvents(auditPath).some(
      (event) =>
        event.kind === 'call' &&
        event.id === id &&
        event.from === 'alpha' &&
        event.to === 'ghost' &&
        event.accepted === false &&
        event.failure === 'offline' &&
        event.refusal === 'none' &&
        event.transportCause === 'target-offline',
    );

  expect(await until(() => hasOfflineRefusal(r.id))).toBe(true);

  // Positive/negative control: an accepted call to online `bravo` writes both `call` (accepted) and
  // `result`, does not satisfy `hasOfflineRefusal`, and flushes behind `r.id` in the FIFO journal so
  // checking zero `result` records for `r.id` afterwards proves `r` was never dispatched.
  const online = await alpha.call({ to: 'bravo', argv: ['echo', 'online'], stdin: null });
  expect(online.failure).toBe('none');
  expect(
    await until(() => {
      const rows = readAuditEvents(auditPath).filter(
        (event) =>
          (event.kind === 'call' || event.kind === 'result') && event.id === online.id,
      );
      return (
        rows.some((event) => event.kind === 'call' && event.accepted === true) &&
        rows.some((event) => event.kind === 'result' && event.failure === 'none')
      );
    }),
  ).toBe(true);
  // Bounded 100ms negative-control ceiling: an online call never produces an offline refusal record.
  expect(await until(() => hasOfflineRefusal(online.id), 100)).toBe(false);

  const offlineEvents = readAuditEvents(auditPath).filter(
    (event) => (event.kind === 'call' || event.kind === 'result') && event.id === r.id,
  );
  expect(offlineEvents).toHaveLength(1);
  expect(offlineEvents[0]).toMatchObject({
    kind: 'call',
    id: r.id,
    from: 'alpha',
    to: 'ghost',
    accepted: false,
    failure: 'offline',
    refusal: 'none',
    transportCause: 'target-offline',
  });
  expect(offlineEvents.filter((event) => event.kind === 'result')).toHaveLength(0);
});

test('a command that overruns its deadline is killed and reported as a timeout', async () => {
  const r = await alpha.call({
    to: 'bravo',
    argv: ['sleeper', '30'],
    stdin: null,
    timeoutMs: 1_500,
  });
  expect(r.failure).toBe('timeout');
});

test('the roster names every registered node, connected or not', async () => {
  const status = await alpha.status();
  expect(status.connected).toBe(true);
  const byId = Object.fromEntries(status.nodes.map((n) => [n.nodeId, n]));
  expect(byId.bravo?.serves).toBe(true);
  expect(byId.ghost?.online).toBe(false);
});

test('a bad token never reaches the contract layer', async () => {
  const impostor = createAgent(
    NodeConfigSchema.parse({
      brokers: [
        { id: 'primary', url: `http://127.0.0.1:${PORT}`, token: 'z'.repeat(40) },
      ],
      nodeId: 'alpha',
      allow: {},
    }),
  );
  // The broker answers the dial and refuses it: wait for that answer, not for a stretch of time.
  expect(
    await until(
      async () => (await impostor.status()).lanes[0]?.lastFailure?.refused === true,
    ),
  ).toBe(true);
  expect(impostor.connected).toBe(false);
  const r = await impostor.call({ to: 'bravo', argv: ['echo', 'hi'], stdin: null });
  expect(r.failure).toBe('transport');
  await impostor.stop();
});

test('a second agent refuses to steal a live agent’s socket', async () => {
  // The failure this pins: an unconditional unlink lets a hand-started second instance silently
  // take the path while the first keeps serving into a socket nobody can reach.
  const socketPath = temporaryFile('claim.sock');
  // A previous failed run may have left anything here — a regular file included, which the
  // framework rightly refuses to touch. The test owns this path; start from a clean one.
  rmSync(socketPath, { force: true });
  const cfg = NodeConfigSchema.parse({
    brokers: [{ id: 'primary', url: `http://127.0.0.1:${PORT}`, token: TOKEN_A }],
    nodeId: 'alpha',
    allow: {},
    agentSocket: socketPath,
  });
  const first = await startAgent(cfg);
  try {
    // The framework's probe-then-unlink refuses a path answered by a live listener instead of
    // silently robbing it — the split-brain my hand-rolled claim used to allow.
    const failure = await startAgent(cfg).then(
      () => undefined,
      (error: unknown) => instanceOf(Error, error),
    );
    // The journal's exclusive lock now catches a second agent BEFORE the socket claim does, and
    // says so in this fleet's words rather than as a syscall. The property under test is unchanged:
    // a second agent is refused rather than allowed to rob a live one.
    expect(failure?.message).toContain('locked by this machine');
    // And it arrives UNWRAPPED, which is the real assertion here. A resource becomes
    // rollback-eligible the moment its `start` is invoked, so every teardown callback must survive
    // a start that produced nothing. When one of ours did not, its own crash joined the rollback
    // and the honest "socket is in use" became an AggregateError about an undefined `shutdown` —
    // a diagnosis destroyed by the cleanup of the thing being diagnosed.
    // Note: stitchkit 0.61 made a failed startup roll back on the application's own shutdown budget
    // (35 seconds on framework defaults); the declared budget keeps rollback bounded, and a 35-second
    // hang regression is caught by the suite's 30-second hang ceiling rather than a wall-clock assert
    // (ADR 0012).
    expect(failure?.constructor.name).toBe('Error');
    // Observable effect on the live owner: the refused second start leaves the first agent serving
    // cleanly on the same Unix door.
    const liveDoor = await fetch('http://localhost/wire/status', { unix: socketPath });
    expect(liveDoor.status).toBe(200);
    // `ready` also asks for a broker, which the first agent may still be dialing.
    expect(LocalStatusSchema.parse(await liveDoor.json())).toMatchObject({
      nodeId: 'alpha',
      application: { lifecycle: 'ready' },
    });
  } finally {
    await first.stop();
  }
  // A REGULAR file at the path is not a dead socket — it is something else, and destroying it
  // silently would be worse than failing. The framework's isSocket() guard is stricter than the
  // hand-rolled claim it replaced, which would have deleted this file without asking.
  await Bun.write(socketPath, '');
  await expect(startAgent(cfg)).rejects.toThrow('not a socket');
  unlinkSync(socketPath);

  // A genuinely stale SOCKET — left by a SIGKILLed process — must be reclaimed without manual help.
  const holder = Bun.spawn([
    'bun',
    '-e',
    `Bun.serve({ unix: ${JSON.stringify(socketPath)}, fetch: () => new Response('x') }); setTimeout(() => {}, 60_000);`,
  ]);
  expect(await until(() => existsSync(socketPath))).toBe(true);
  holder.kill(9);
  await holder.exited;
  const second = await startAgent(cfg);
  expect(second.socketPath).toBe(socketPath);
  await second.stop();
});

test('an allowed command finds the runtime that the agent itself runs on', async () => {
  // Regression for a defect that blocked the fleet dashboard build: under systemd the service has a
  // minimal PATH, and a script with the shebang `#!/usr/bin/env bun` failed before its first line of
  // code. We check through the whole wire with a real script with such a shebang, not on a mock of the
  // environment.

  const runtimeDir = dirname(process.execPath);
  const profile = CommandProfileSchema.parse({
    bin: '/bin/echo',
    env: { inherit: ['PATH'] },
  });

  // Exactly the systemd case: PATH is minimal, the runtime is not in it — we prepend it.
  const bare = childEnv('alpha', profile, { PATH: '/usr/bin:/bin' });
  expect(bare.PATH).toBe(`${runtimeDir}:/usr/bin:/bin`);
  // The machine's own paths must survive: replacing PATH would break commands that need
  // /usr/local/bin, instead of fixing the one.
  expect(bare.PATH).toContain('/usr/bin');

  // Already there — we do not duplicate it.
  const already = childEnv('alpha', profile, { PATH: `${runtimeDir}:/usr/bin` });
  expect(already.PATH).toBe(`${runtimeDir}:/usr/bin`);

  // The node secret does not travel into the command.
  expect(
    childEnv('alpha', profile, { PATH: '', STITCHWIRE_TOKEN: 'secret' }).STITCHWIRE_TOKEN,
  ).toBeUndefined();

  const script = temporaryFile('shebang-probe');
  await Bun.write(script, '#!/usr/bin/env bun\nconsole.log("runtime found")\n');
  await Bun.spawn(['chmod', '+x', script]).exited;

  const shebangNode = createAgent(
    NodeConfigSchema.parse({
      brokers: [{ id: 'primary', url: `http://127.0.0.1:${PORT}`, token: TOKEN_B }],
      nodeId: 'bravo',
      allow: { probe: { bin: script, timeoutMs: 900_000 } },
    }),
  );
  await waitConnected(shebangNode);
  try {
    const r = await alpha.call({ to: 'bravo', argv: ['probe'], stdin: null });
    expect(r.failure).toBe('none');
    expect(r.stdout.trim()).toBe('runtime found');
  } finally {
    await shebangNode.stop();
  }
});

test('large output arrives through a pipe in full, not just up to the pipe buffer', async () => {
  // Regression for a silent data loss: `process.exit()` cut the process off without waiting for stdout
  // to drain, and exactly 65536 bytes went into the pipe — with a zero exit code and an empty stderr.
  // To a file everything arrived, so the defect hid from any check made through `>`.
  const script = temporaryFile('bigout.ts');
  await Bun.write(
    script,
    `const payload = 'x'.repeat(800_000)\n` +
      'await Bun.write(Bun.stdout, payload)\n' +
      'process.exitCode = 0\n',
  );
  const proc = Bun.spawn(['bun', script], { stdout: 'pipe' });
  const text = await new Response(proc.stdout).text();
  await proc.exited;
  expect(text.length).toBe(800_000);
  // Specifically through a pipe: with a file this defect never showed.
  expect(text.length).toBeGreaterThan(65_536);
});

test('the doctor does not stay silent about an allowed command without a binary', async () => {
  const ghost = createAgent(
    NodeConfigSchema.parse({
      brokers: [{ id: 'primary', url: `http://127.0.0.1:${PORT}`, token: TOKEN_B }],
      nodeId: 'bravo',
      allow: {
        real: {
          bin: '/bin/echo',
          callerArgs: { mode: 'append', maxCount: 64, maxBytes: 65536 },
          stdin: { mode: 'text', maxBytes: 1048576 },
          env: { inherit: ['HOME', 'LANG', 'LC_ALL', 'PATH', 'TERM', 'TMPDIR'] },
          timeoutMs: 900_000,
          concurrency: 128,
        },
        ghost: {
          bin: '/opt/nonexistent/ghost',
          callerArgs: { mode: 'append', maxCount: 64, maxBytes: 65536 },
          stdin: { mode: 'text', maxBytes: 1048576 },
          env: { inherit: ['HOME', 'LANG', 'LC_ALL', 'PATH', 'TERM', 'TMPDIR'] },
          timeoutMs: 900_000,
          concurrency: 128,
        },
      },
    }),
  );
  await waitConnected(ghost);
  try {
    const status = await ghost.status();
    const byName = Object.fromEntries(status.allow.map((a) => [a.name, a.present]));
    expect(byName.real).toBe(true);
    // Previously the status listed the name and stayed silent about the file being absent: the same
    // class as someone else's scar with `command -v nginx || exit 0` — a "success" that checked
    // nothing.
    expect(byName.ghost).toBe(false);
  } finally {
    await ghost.stop();
  }
});
