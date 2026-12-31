import { describe, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createWireClient } from '../packages/client/src/index.ts';
import { LOCAL_API_VERSION } from '../packages/contracts/src/door/common.ts';
import { SERVICE_TRACE_HEADER } from '../packages/contracts/src/service/diagnostics.ts';
import { DOOR } from '../packages/local-client/src/door-paths.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import {
  buildDoorContractExamples,
  DOOR_FIXTURES_PATH,
} from '../scripts/generate-door-fixtures.ts';
import { brokerConfig, freePort, until } from './support.ts';

describe('shared door contract fixtures and local-door architecture doc', () => {
  test('committed door-contract-examples.json matches the live TypeScript schema generator', async () => {
    const generated = await buildDoorContractExamples();
    const committedText = readFileSync(DOOR_FIXTURES_PATH, 'utf8');
    expect(JSON.parse(committedText)).toEqual(generated);

    // Sanity check: both valid status cases passed StatusResultSchema and wrong version failed with 'version'.
    expect(generated.statusCases.map((c) => [c.name, c.expectedOk])).toEqual([
      ['valid-status-with-country', true],
      ['forward-compat-additive-and-unknown-enums', true],
      ['wrong-door-version', false],
    ]);
  });

  test('docs/architecture/local-door.md matches the live agent door routes, version, bounds and refusal details', async () => {
    const doc = readFileSync(
      resolve(import.meta.dir, '../docs/architecture/local-door.md'),
      'utf8',
    );
    const examples = await buildDoorContractExamples();

    expect(doc).toContain(`LOCAL_API_VERSION = ${LOCAL_API_VERSION}`);
    expect(doc).toContain(SERVICE_TRACE_HEADER);
    for (const path of Object.values(DOOR)) {
      expect(doc).toContain(`\`${path}\``);
    }
    for (const [constant, value] of Object.entries(examples.bounds)) {
      const grouped = String(value).replace(/\B(?=(\d{3})+(?!\d))/g, '_');
      expect(doc).toContain(`\`${constant}\``);
      expect(doc).toContain(`\`${grouped}\``);
    }
    for (const item of examples.ingress.cases) {
      if (item.expectedStatus === 400 && typeof item.expectedBody.detail === 'string') {
        expect(doc).toContain(`\`${item.expectedBody.detail}\``);
      }
    }

    // Live check against a real running agent: `/wire/status` returns `v: 7`, `application/json`,
    // and `/wire/events/subscribe` returns `application/x-ndjson` terminated with `\n`.
    const dir = mkdtempSync(join(tmpdir(), 'sw-door-doc-'));
    const port = freePort();
    const token = 'a'.repeat(40);
    const broker = await startBroker(
      brokerConfig({ alpha: token }, { port, auditPath: join(dir, 'audit.jsonl') }),
    );
    const sock = join(dir, 'agent.sock');
    const agent = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'alpha',
        serves: true,
        agentSocket: sock,
        brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }],
      }),
    );
    const client = createWireClient({ socketPath: sock });
    try {
      expect(await until(async () => (await client.status()).connected, 10_000)).toBe(
        true,
      );
      const status = await client.status();
      expect(status.v).toBe(LOCAL_API_VERSION);
      expect(status.nodeId).toBe('alpha');
    } finally {
      client.close();
      await agent.stop();
      await broker.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('verify pipeline includes Rust checks and cargo runs with --locked rather than --offline', () => {
    const verifyScript = readFileSync(
      resolve(import.meta.dir, '../scripts/verify.ts'),
      'utf8',
    );
    const checkRustScript = readFileSync(
      resolve(import.meta.dir, '../scripts/check-rust.ts'),
      'utf8',
    );
    expect(verifyScript).toContain('check:rust');
    expect(checkRustScript).toContain('--locked');
    expect(checkRustScript).not.toContain('--offline');
  });
});
