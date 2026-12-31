import { expect, test } from 'bun:test';
import {
  closeSync,
  mkdtempSync,
  openSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import { freePort } from './support.ts';

test('startAgent trims oversized agent.log in place to 0600 and continues appending cleanly', async () => {
  const root = mkdtempSync('/tmp/wire-agent-log-');
  const logPath = join(root, 'agent.log');
  const socketPath = join(root, 'agent.sock');
  const deadPort = freePort();
  // Pre-seed agent.log well beyond the 8 KiB test ceiling.
  const seedLines = Array.from(
    { length: 400 },
    (_, i) => `2026-12-30T00:00:00.000Z [wire] old-line-${i} ${'a'.repeat(50)}`,
  ).join('\n');
  writeFileSync(logPath, `${seedLines}\n`, { mode: 0o644 });
  expect(statSync(logPath).size).toBeGreaterThan(24_000);

  const script = `
    import { NodeConfigSchema } from './packages/runtime/src/config/node.ts';
    import { startAgent } from './packages/runtime/src/node/agent-application.ts';
    import { wireLogger } from './packages/runtime/src/logger.ts';
    const [socketPath, logPath, portRaw] = process.argv.slice(1);
    const config = NodeConfigSchema.parse({
      brokers: [{ id: 'primary', url: 'http://127.0.0.1:' + portRaw, token: 'a'.repeat(40) }],
      nodeId: 'log-trim-node',
      serves: false,
      agentSocket: socketPath,
    });
    const agent = await startAgent(config, undefined, undefined, {
      agentLog: { path: logPath, maxBytes: 8192, keepBytes: 2048, checkEveryMs: 50 },
    });
    // Append past the ceiling again to trigger a second periodic trim while running.
    for (let i = 0; i < 120; i += 1) {
      wireLogger.error('[wire] burst-' + i + ' ' + 'b'.repeat(70));
    }
    await Bun.sleep(150);
    wireLogger.error('[wire] AFTER-TRIM-SENTINEL');
    await agent.stop();
  `;
  const fd = openSync(logPath, 'a');
  try {
    const child = Bun.spawnSync(
      ['bun', '-e', script, socketPath, logPath, String(deadPort)],
      {
        cwd: process.cwd(),
        stdout: fd,
        stderr: fd,
        timeout: 15_000,
      },
    );
    expect(child.exitCode).toBe(0);
  } finally {
    closeSync(fd);
  }

  try {
    const info = statSync(logPath);
    expect(info.size).toBeLessThanOrEqual(8192);
    expect(info.mode & 0o777).toBe(0o600);
    const raw = readFileSync(logPath);
    expect(raw.includes(0)).toBe(false);
    const text = raw.toString('utf8');
    expect(text).toContain('AFTER-TRIM-SENTINEL');
    expect(text).not.toContain('old-line-0 ');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}, 20_000);
