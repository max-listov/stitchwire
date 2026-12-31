import { afterEach, describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import { createWireClient } from '../packages/client/src/index.ts';
import { WIRE_PROTOCOL_VERSION } from '../packages/contracts/src/protocol/protocol-version.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import {
  BriefStatusSchema,
  evaluateBrokerCeiling,
} from '../packages/runtime/src/cli/commands/status-brief.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { brokerConfig, freePort, until } from './support.ts';

const REPO_ROOT = join(import.meta.dir, '..');
const CLI = join(REPO_ROOT, 'packages', 'runtime', 'src', 'cli', 'main.ts');
const cleanups: Array<() => Promise<unknown> | unknown> = [];
const tempDirs: string[] = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    try {
      await fn?.();
    } catch {
      // Best-effort cleanup.
    }
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

const SettleProbeSchema = z.object({
  ok: z.boolean(),
  error: z.string().nullable(),
  installedVersions: z.array(z.string()),
  said: z.array(z.string()),
});

/**
 * Runs the real `settle()` + `aboveCeiling()` in a fresh process with `STITCHWIRE_CONFIG_DIR`
 * pointing at the test directory (because `paths` binds its config folder once at module load).
 */
async function runSettleProbe(
  configDir: string,
  runningVersion: string,
): Promise<z.infer<typeof SettleProbeSchema>> {
  const script = `
    import { aboveCeiling } from ${JSON.stringify(join(REPO_ROOT, 'packages', 'runtime', 'src', 'cli', 'commands', 'status-brief.ts'))};
    import { RELEASE_VERSION } from ${JSON.stringify(join(REPO_ROOT, 'packages', 'runtime', 'src', 'release-version.ts'))};
    import { settle } from ${JSON.stringify(join(REPO_ROOT, 'packages', 'runtime', 'src', 'service', 'settle.ts'))};
    const installedVersions = [];
    const said = [];
    let version = ${JSON.stringify(runningVersion)};
    const half = {
      name: 'stitchwire-agent',
      role: 'agent',
      program: '/nowhere/stitchwire',
      isCurrent: async () => false,
      read: async () => ({ version, connected: true }),
      owns: async () => false,
      status: async () => ({
        installed: true, running: true, pid: 123, lastExit: null,
        unfinished: false, log: '/tmp/agent.log', remark: null,
      }),
      install: async () => {
        version = RELEASE_VERSION;
        installedVersions.push(version);
        return { action: 'updated', pid: 124 };
      },
      uninstall: async () => false,
    };
    try {
      await settle([{ half, isWanted: true }], {
        version: RELEASE_VERSION,
        aboveCeiling,
        say: (line) => said.push(line),
      });
      process.stdout.write(JSON.stringify({ ok: true, error: null, installedVersions, said }));
    } catch (error) {
      process.stdout.write(JSON.stringify({
        ok: false,
        error: error instanceof Error ? error.message : String(error),
        installedVersions,
        said,
      }));
    }
  `;
  const child = Bun.spawn(['bun', '-e', script], {
    stdout: 'pipe',
    stderr: 'pipe',
    env: {
      PATH: process.env.PATH,
      HOME: configDir,
      STITCHWIRE_CONFIG_DIR: configDir,
    },
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  expect({ code, stderr }).toEqual({ code: 0, stderr: '' });
  return SettleProbeSchema.parse(JSON.parse(stdout));
}

async function runBriefStatus(configDir: string) {
  const child = Bun.spawn(['bun', CLI, 'status', '--brief', '--json'], {
    stdout: 'pipe',
    stderr: 'pipe',
    env: {
      PATH: process.env.PATH,
      HOME: configDir,
      STITCHWIRE_CONFIG_DIR: configDir,
    },
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  expect({ code, stderr }).toEqual({ code: 0, stderr: '' });
  return BriefStatusSchema.parse(JSON.parse(stdout));
}

const AuditFrameSchema = z.object({
  event: z.object({
    kind: z.string().optional(),
    nodeId: z.string().optional(),
  }),
});

function countAuditRefusals(auditPath: string, nodeId: string): number {
  if (!existsSync(auditPath)) return 0;
  let count = 0;
  for (const line of readFileSync(auditPath, 'utf8').split('\n')) {
    if (!line.trim()) continue;
    const parsed = AuditFrameSchema.parse(JSON.parse(line));
    if (parsed.event.kind === 'connect-refused' && parsed.event.nodeId === nodeId)
      count += 1;
  }
  return count;
}

describe('updating a node while one broker is dead', () => {
  test('a broker that answers without stating a release does not count as a living broker', async () => {
    const onlyMute = evaluateBrokerCeiling(
      [{ lane: 'mute', version: null, error: 'states no release' }],
      '1.0.0',
    );
    expect(onlyMute.hasLivingBroker).toBe(false);
    expect(onlyMute.ceiling.maxVersion).toBe('1.0.0');
    expect(onlyMute.ceiling.reason).toContain('broker mute states no release');
    expect(onlyMute.ceiling.reason).toContain('no broker answered with a release');

    const withLiving = evaluateBrokerCeiling(
      [
        { lane: 'mute', version: null, error: 'states no release' },
        { lane: 'live', version: '2.0.0' },
      ],
      '1.0.0',
    );
    expect(withLiving.hasLivingBroker).toBe(true);
    expect(withLiving.ceiling.maxVersion).toBe('2.0.0');
    expect(withLiving.silentNotice).toContain('broker mute states no release');
    expect(withLiving.silentNotice).toContain('stays connected through the remaining');

    // Live HTTP check: take a real broker `/health` snapshot, drop `brokerVersion`, and serve it
    // as an earlier-release broker that states no release. As the sole broker, settle must refuse.
    const dir = makeTempDir('sw-mute-brk-');
    const seedPort = freePort();
    const seedBroker = await startBroker(
      brokerConfig(
        { alpha: 'a'.repeat(40) },
        {
          port: seedPort,
          auditPath: join(dir, 'seed-audit.jsonl'),
        },
      ),
    );
    const seedPayload = z
      .record(z.string(), z.unknown())
      .parse(await (await fetch(`http://127.0.0.1:${seedPort}/health`)).json());
    await seedBroker.stop();
    const { brokerVersion: _omitted, ...withoutRelease } = seedPayload;

    const muteServer = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: () => Response.json(withoutRelease),
    });
    cleanups.push(() => muteServer.stop(true));

    const configDir = join(dir, 'cfg');
    mkdirSync(configDir);
    writeFileSync(
      join(configDir, 'node.json'),
      JSON.stringify({
        nodeId: 'alpha',
        agentSocket: join(dir, 'alpha.sock'),
        brokers: [
          {
            id: 'mute',
            url: `http://127.0.0.1:${muteServer.port}`,
            token: 'a'.repeat(40),
          },
        ],
      }),
      { mode: 0o600 },
    );

    const res = await runSettleProbe(configDir, '0.1.2');
    expect(res.ok).toBe(false);
    expect(res.error).toMatch(
      /broker mute states no release.*no broker answered with a release/,
    );
    expect(res.installedVersions).toEqual([]);
  });

  test('two brokers, one dead: service settle installs the new version, warns about the dead one, and calls go through the living broker', async () => {
    const dir = makeTempDir('sw-dead-brk-ok-');
    const livePort = freePort();
    const deadPort = freePort();
    const tokens = { alpha: 'a'.repeat(40), beta: 'b'.repeat(40) };
    const broker = await startBroker(
      brokerConfig(tokens, {
        port: livePort,
        auditPath: join(dir, 'live-audit.jsonl'),
        commandGrants: [{ caller: 'alpha', targets: ['beta'], command: 'echo' }],
      }),
      { brokerVersion: RELEASE_VERSION },
    );
    cleanups.push(() => broker.stop());

    const configDir = join(dir, 'cfg');
    mkdirSync(configDir);
    writeFileSync(
      join(configDir, 'node.json'),
      JSON.stringify({
        nodeId: 'alpha',
        agentSocket: join(dir, 'alpha.sock'),
        brokers: [
          { id: 'live', url: `http://127.0.0.1:${livePort}`, token: tokens.alpha },
          { id: 'dead', url: `http://127.0.0.1:${deadPort}`, token: tokens.alpha },
        ],
      }),
      { mode: 0o600 },
    );

    const [res, brief] = await Promise.all([
      runSettleProbe(configDir, '0.1.2'),
      runBriefStatus(configDir),
    ]);
    expect(res.ok).toBe(true);
    expect(res.installedVersions).toEqual([RELEASE_VERSION]);
    expect(
      res.said.some(
        (line) =>
          line.includes('broker dead did not answer') &&
          line.includes('stays connected through the remaining'),
      ),
    ).toBe(true);
    expect(brief.update).toEqual({
      maxVersion: RELEASE_VERSION,
      reason: expect.stringContaining('broker dead did not answer'),
    });

    // Live proof: updated agents connect through the living broker and carry calls.
    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'beta.sock'),
        brokers: [
          { id: 'live', url: `http://127.0.0.1:${livePort}`, token: tokens.beta },
        ],
        allow: {
          echo: {
            bin: '/bin/echo',
            callerArgs: { mode: 'append', maxCount: 4, maxBytes: 256 },
          },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta.stop());
    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'alpha.sock'),
        brokers: [
          { id: 'live', url: `http://127.0.0.1:${livePort}`, token: tokens.alpha },
          { id: 'dead', url: `http://127.0.0.1:${deadPort}`, token: tokens.alpha },
        ],
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => alpha.stop());
    const client = createWireClient({ socketPath: join(dir, 'alpha.sock') });
    cleanups.push(() => client.close());
    expect(
      await until(async () => {
        const st = await client.status();
        return st.connected && st.nodes.some((n) => n.nodeId === 'beta' && n.online);
      }, 5_000),
    ).toBe(true);
    const call = await client.call({
      to: 'beta',
      argv: ['echo', 'via-live'],
      timeoutMs: 5_000,
    });
    expect(call.failure).toBe('none');
    expect(call.stdout.trim()).toBe('via-live');
  });

  test('living broker is older than target while second broker is dead: settle refuses before any change', async () => {
    const dir = makeTempDir('sw-dead-brk-old-');
    const olderPort = freePort();
    const deadPort = freePort();
    const tokens = { alpha: 'a'.repeat(40) };
    const broker = await startBroker(
      brokerConfig(tokens, {
        port: olderPort,
        auditPath: join(dir, 'older-audit.jsonl'),
      }),
      { brokerVersion: '0.1.2' },
    );
    cleanups.push(() => broker.stop());

    const configDir = join(dir, 'cfg');
    mkdirSync(configDir);
    writeFileSync(
      join(configDir, 'node.json'),
      JSON.stringify({
        nodeId: 'alpha',
        agentSocket: join(dir, 'alpha.sock'),
        brokers: [
          { id: 'older', url: `http://127.0.0.1:${olderPort}`, token: tokens.alpha },
          { id: 'dead', url: `http://127.0.0.1:${deadPort}`, token: tokens.alpha },
        ],
      }),
      { mode: 0o600 },
    );

    const [res, brief] = await Promise.all([
      runSettleProbe(configDir, '0.1.2'),
      runBriefStatus(configDir),
    ]);
    expect(res.ok).toBe(false);
    expect(res.error).toMatch(/broker older runs 0\.1\.2.*highest version is 0\.1\.2/);
    expect(res.installedVersions).toEqual([]);
    expect(brief.update?.maxVersion).toBe('0.1.2');
  });

  test('both brokers dead: settle refuses before any change and previous version stays untouched', async () => {
    const dir = makeTempDir('sw-dead-brk-both-');
    const deadA = freePort();
    const deadB = freePort();
    const configDir = join(dir, 'cfg');
    mkdirSync(configDir);
    writeFileSync(
      join(configDir, 'node.json'),
      JSON.stringify({
        nodeId: 'alpha',
        agentSocket: join(dir, 'alpha.sock'),
        brokers: [
          { id: 'a', url: `http://127.0.0.1:${deadA}`, token: 'a'.repeat(40) },
          { id: 'b', url: `http://127.0.0.1:${deadB}`, token: 'a'.repeat(40) },
        ],
      }),
      { mode: 0o600 },
    );

    const [res, brief] = await Promise.all([
      runSettleProbe(configDir, '0.1.2'),
      runBriefStatus(configDir),
    ]);
    expect(res.ok).toBe(false);
    expect(res.error).toMatch(
      /broker a did not answer.*broker b did not answer.*no broker answered/,
    );
    expect(res.installedVersions).toEqual([]);
    expect(brief.update).toEqual({
      maxVersion: RELEASE_VERSION,
      reason: expect.stringContaining('no broker answered with a release'),
    });
  });

  test('dead broker returns older (incompatible protocol), backs off without tight retries while living broker serves, then reconnects automatically when upgraded', async () => {
    const dir = makeTempDir('sw-dead-brk-return-');
    const livePort = freePort();
    const returningPort = freePort();
    const tokens = { alpha: 'a'.repeat(40), beta: 'b'.repeat(40) };

    const liveBroker = await startBroker(
      brokerConfig(tokens, {
        port: livePort,
        auditPath: join(dir, 'live-audit.jsonl'),
        commandGrants: [{ caller: 'alpha', targets: ['beta'], command: 'echo' }],
      }),
    );
    let liveStopped = false;
    cleanups.push(async () => {
      if (!liveStopped) await liveBroker.stop();
    });

    const reconnect = { minDelayMs: 150, maxDelayMs: 500 };
    const beta = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'beta',
        agentSocket: join(dir, 'beta.sock'),
        brokers: [
          {
            id: 'live',
            url: `http://127.0.0.1:${livePort}`,
            token: tokens.beta,
            reconnect,
          },
          {
            id: 'returning',
            url: `http://127.0.0.1:${returningPort}`,
            token: tokens.beta,
            reconnect,
          },
        ],
        allow: {
          echo: {
            bin: '/bin/echo',
            callerArgs: { mode: 'append', maxCount: 4, maxBytes: 256 },
          },
        },
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => beta.stop());

    const alpha = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        agentSocket: join(dir, 'alpha.sock'),
        brokers: [
          {
            id: 'live',
            url: `http://127.0.0.1:${livePort}`,
            token: tokens.alpha,
            reconnect,
          },
          {
            id: 'returning',
            url: `http://127.0.0.1:${returningPort}`,
            token: tokens.alpha,
            reconnect,
          },
        ],
      }),
      undefined,
      undefined,
      { legacyAgentSocket: null },
    );
    cleanups.push(() => alpha.stop());

    const client = createWireClient({ socketPath: join(dir, 'alpha.sock') });
    cleanups.push(() => client.close());

    // Initially connected to `live` only; `returning` is dead.
    expect(
      await until(async () => {
        const st = await client.status();
        return (
          st.lanes.find((l) => l.id === 'live')?.connected === true &&
          st.lanes.find((l) => l.id === 'returning')?.connected === false &&
          st.nodes.some((n) => n.nodeId === 'beta' && n.online)
        );
      }, 5_000),
    ).toBe(true);

    // Stage 1: dead broker comes back OLDER (protocol window [1, 1] while agent speaks current).
    const oldAuditPath = join(dir, 'old-audit.jsonl');
    const oldBroker = await startBroker(
      brokerConfig(tokens, {
        port: returningPort,
        auditPath: oldAuditPath,
        commandGrants: [{ caller: 'alpha', targets: ['beta'], command: 'echo' }],
      }),
      { protocolWindow: { min: 1, current: 1 }, brokerVersion: '0.69.0' },
    );
    let oldStopped = false;
    cleanups.push(async () => {
      if (!oldStopped) await oldBroker.stop();
    });

    // Wait until `alpha` observes the handshake refusal from the older broker.
    expect(
      await until(async () => {
        const st = await client.status();
        const lane = st.lanes.find((l) => l.id === 'returning');
        return lane?.connected === false && lane.lastFailure?.refused === true;
      }, 5_000),
    ).toBe(true);

    // Measure retry rate under backoff: at `150 -> 300 -> 500 ms`, a 700 ms window yields only a
    // few attempts (not a tight reconnect loop), while `live` continues serving calls cleanly.
    const duringOld = await client.call({
      to: 'beta',
      argv: ['echo', 'still-on-live'],
      timeoutMs: 5_000,
    });
    expect(duringOld.failure).toBe('none');
    expect(duringOld.stdout.trim()).toBe('still-on-live');
    await Bun.sleep(700);

    // Stage 2: older broker is upgraded to current protocol window; stop `oldBroker` first so its
    // audit journal flushes cleanly before we count all recorded refusal attempts.
    await oldBroker.stop();
    oldStopped = true;
    const totalRefusals = countAuditRefusals(oldAuditPath, 'alpha');
    // Initial refusal + backoff retries (150 -> 300 -> 500 ms) over ~700 ms: bounded, no tight loop.
    expect(totalRefusals).toBeGreaterThanOrEqual(2);
    expect(totalRefusals).toBeLessThanOrEqual(5);

    const upgradedBroker = await startBroker(
      brokerConfig(tokens, {
        port: returningPort,
        auditPath: join(dir, 'upgraded-audit.jsonl'),
        commandGrants: [{ caller: 'alpha', targets: ['beta'], command: 'echo' }],
      }),
      { protocolWindow: { min: 1, current: WIRE_PROTOCOL_VERSION } },
    );
    cleanups.push(() => upgradedBroker.stop());

    expect(
      await until(async () => {
        const st = await client.status();
        const liveLane = st.lanes.find((l) => l.id === 'live');
        const retLane = st.lanes.find((l) => l.id === 'returning');
        return liveLane?.connected === true && retLane?.connected === true;
      }, 5_000),
    ).toBe(true);

    // Stop `live` to prove calls now succeed over the automatically rejoined `returning` broker.
    await liveBroker.stop();
    liveStopped = true;
    expect(
      await until(async () => {
        const st = await client.status();
        return (
          st.lanes.find((l) => l.id === 'returning')?.connected === true &&
          st.nodes.some((n) => n.nodeId === 'beta' && n.online)
        );
      }, 5_000),
    ).toBe(true);
    const afterUpgrade = await client.call({
      to: 'beta',
      argv: ['echo', 'via-upgraded'],
      timeoutMs: 5_000,
    });
    expect(afterUpgrade.failure).toBe('none');
    expect(afterUpgrade.stdout.trim()).toBe('via-upgraded');
  });
});
