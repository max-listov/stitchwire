import { expect, test } from 'bun:test';
import { existsSync, readFileSync } from 'node:fs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { runInNewContext } from 'node:vm';
import { bindUnixSocket } from 'stitchkit/files';
import { z } from 'zod';
import { createExampleCatalogHandler, descriptor } from '../examples/service/run.ts';
import * as clientConnect from '../packages/client/src/connect.ts';
import * as clientContracts from '../packages/client/src/contracts.ts';
import * as clientEnrollment from '../packages/client/src/enrollment.ts';
import * as clientFleet from '../packages/client/src/fleet.ts';
import * as clientSdk from '../packages/client/src/index.ts';
import {
  createWireClient,
  type ServiceCall,
  type ServiceOutcome,
  type WireClient,
} from '../packages/client/src/index.ts';
import * as clientProduct from '../packages/client/src/product.ts';
import * as clientServer from '../packages/client/src/server.ts';
import { createServiceIngress } from '../packages/client/src/server.ts';
import { ServiceCallSchema } from '../packages/contracts/src/service/contracts.ts';
import type { ServiceGrant } from '../packages/contracts/src/service/policy-schema.ts';
import type { BrokerHandle } from '../packages/runtime/src/broker/contracts.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { startAgent } from '../packages/runtime/src/node/agent-application.ts';
import type { AgentHandle } from '../packages/runtime/src/node/agent-contract.ts';
import {
  assertClientSupport,
  assertRootReadmeClientSupport,
} from '../scripts/client-support.ts';
import { buildRuntimePackageManifest } from '../scripts/pack-runtime-package.ts';
import { fieldsOf } from './narrow.ts';
import { brokerConfig, brokerLane, freePort, waitConnected } from './support.ts';
import { temporaryFile } from './temporary.ts';

/**
 * Every command and import the two READMEs show exists in this tree.
 *
 * A reader copies these blocks before reading anything else, so a script renamed, a file moved or
 * an export dropped must fail here rather than on the first machine that follows the README. A
 * command line this check does not recognise is itself a problem: an unchecked line is the place a
 * stale instruction would hide.
 */
const root = resolve(import.meta.dir, '..');
const rootManifest = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8'));
const clientManifest = JSON.parse(
  readFileSync(resolve(root, 'packages/client/package.json'), 'utf8'),
);
const runtimeName = z.string().parse(buildRuntimePackageManifest(rootManifest).name);
const clientInstallPackages = [
  z.string().parse(clientManifest.name),
  ...Object.keys(fieldsOf(clientManifest.peerDependencies)),
];
const repository = /github\.com\/([^/]+\/[^/.]+)(?:\.git)?$/.exec(
  rootManifest.repository.url,
)?.[1];
const clientEntries = new Map<string, object>([
  ['@stitchwire/client', clientSdk],
  ['@stitchwire/client/connect', clientConnect],
  ['@stitchwire/client/contracts', clientContracts],
  ['@stitchwire/client/enrollment', clientEnrollment],
  ['@stitchwire/client/fleet', clientFleet],
  ['@stitchwire/client/product', clientProduct],
  ['@stitchwire/client/server', clientServer],
]);

test('the entries the READMEs are checked against are the ones the package exports', () => {
  expect([...clientEntries.keys()].sort()).toEqual(
    Object.keys(clientManifest.exports)
      .map((subpath) => `${clientManifest.name}${subpath.slice(1)}`)
      .sort(),
  );
});

type Block = { lang: string; body: string };
function fencedBlocks(markdown: string): Block[] {
  return [...markdown.matchAll(/^```(\w*)\n([\s\S]*?)^```$/gm)].map(([, lang, body]) => ({
    lang: lang ?? '',
    body: body ?? '',
  }));
}

/** One shell line against the tree; `undefined` means it was checked and holds. */
function commandProblem(line: string): string | undefined {
  const words = line.split(/\s+/);
  const [tool, verb, ...rest] = words;
  if (line === 'bun install --frozen-lockfile --ignore-scripts')
    return existsSync(resolve(root, 'bun.lock')) ? undefined : 'no bun.lock';
  if (tool === 'bun' && verb === 'run')
    return rest[0] !== undefined && rest[0] in rootManifest.scripts
      ? undefined
      : `no script ${rest[0]}`;
  if (tool === 'bun' && verb?.startsWith('scripts/'))
    return existsSync(resolve(root, verb)) ? undefined : `no file ${verb}`;
  if ((tool === 'bun' && verb === 'add') || (tool === 'npm' && verb === 'install')) {
    const packages = rest.filter((word) => !word.startsWith('-'));
    const expected = rest.includes('-g') ? [runtimeName] : clientInstallPackages;
    const exactMatch =
      packages.length === expected.length &&
      new Set(packages).size === packages.length &&
      expected.every((pkg) => packages.includes(pkg));
    return exactMatch
      ? undefined
      : `installs ${packages.join(' ')}, expected ${expected.join(' ')}`;
  }
  if (tool === 'bunx')
    return verb === runtimeName
      ? undefined
      : `runs ${verb}, the package is ${runtimeName}`;
  if (tool === 'git' && verb === 'clone')
    return rest[0] === `https://github.com/${repository}.git`
      ? undefined
      : `clones ${rest[0]}`;
  if (tool === 'cd')
    return verb === repository?.split('/')[1] ? undefined : `enters ${verb}`;
  if (tool === 'curl') {
    const url = words.find((word) => word.startsWith('https://'));
    // `devkit installable seal` writes `install.sh` into every release under this one name.
    return url === `https://github.com/${repository}/releases/latest/download/install.sh`
      ? undefined
      : `fetches ${url} outside ${repository}`;
  }
  return `unchecked command: ${line}`;
}

function shellProblems(body: string): string[] {
  return body
    .split('\n')
    .map((line) => line.replace(/\s+#.*$/, '').trim())
    .filter((line) => line !== '' && !line.startsWith('#'))
    .flatMap((line) => commandProblem(line) ?? []);
}

function typescriptProblems(body: string): string[] {
  const problems: string[] = [];
  for (const [, names, from] of body.matchAll(/^import \{([^}]+)\} from '([^']+)';$/gm)) {
    const entry = clientEntries.get(from ?? '');
    if (entry === undefined) {
      problems.push(`imports ${from}, not a client entry`);
      continue;
    }
    for (const name of (names ?? '').split(',').map((part) => part.trim()))
      if (!(name in entry)) problems.push(`${from} exports no ${name}`);
  }
  // A path written into the example is a path the reader's agent may not have.
  for (const [literal] of body.matchAll(/'\/[^']*'/g))
    problems.push(`hard-coded path ${literal}`);
  using probe = createWireClient({ socketPath: temporaryFile('no-agent-here.sock') });
  for (const [, method] of body.matchAll(/\bwire\.(\w+)\(/g))
    if (typeof Reflect.get(probe, method ?? '') !== 'function')
      problems.push(`the client has no ${method}()`);
  return problems;
}

async function readmeProblems(markdown: string): Promise<string[]> {
  const problems: string[] = [];
  for (const block of fencedBlocks(markdown)) {
    if (['bash', 'sh'].includes(block.lang)) problems.push(...shellProblems(block.body));
    else if (block.lang === 'ts')
      problems.push(...(await typescriptProblems(block.body)));
  }
  for (const [, command] of markdown.matchAll(/`((?:bun|bunx|npm) [^`]+)`/g))
    problems.push(...shellProblems(command ?? ''));
  return problems;
}

test('every command and import in both READMEs exists in this tree', async () => {
  for (const path of ['README.md', 'packages/client/README.md']) {
    const markdown = readFileSync(resolve(root, path), 'utf8');
    expect(fencedBlocks(markdown).length).toBeGreaterThan(0);
    expect({ path, problems: await readmeProblems(markdown) }).toEqual({
      path,
      problems: [],
    });
  }
  assertRootReadmeClientSupport(
    readFileSync(resolve(root, 'README.md'), 'utf8'),
    clientManifest,
  );
  assertClientSupport(
    readFileSync(resolve(root, 'packages/client/README.md'), 'utf8'),
    clientManifest,
  );
});

test('a stale script, file, package, export, socket path or method is reported by name', async () => {
  const stale = [
    '```bash',
    'bun run example:missing',
    'bun scripts/missing.ts',
    'bun add @stitchwire/clients',
    'bun add @stitchwire/client',
    'npm install @stitchwire/client stitchkit zod undeclared-pkg',
    'curl -fsSL https://github.com/someone/else/releases/latest/download/install.sh | sh',
    'make install',
    '```',
    '```ts',
    "import { createWireClient, notExported } from '@stitchwire/client';",
    "using wire = createWireClient({ socketPath: '/var/run/agent.sock' });",
    'await wire.invokeEverything();',
    '```',
  ].join('\n');
  expect(await readmeProblems(stale)).toEqual([
    'no script example:missing',
    'no file scripts/missing.ts',
    `installs @stitchwire/clients, expected ${clientInstallPackages.join(' ')}`,
    `installs @stitchwire/client, expected ${clientInstallPackages.join(' ')}`,
    `installs @stitchwire/client stitchkit zod undeclared-pkg, expected ${clientInstallPackages.join(' ')}`,
    `fetches https://github.com/someone/else/releases/latest/download/install.sh outside ${repository}`,
    'unchecked command: make install',
    '@stitchwire/client exports no notExported',
    "hard-coded path '/var/run/agent.sock'",
    'the client has no invokeEverything()',
  ]);
});

const CLOSERS: Record<string, string> = { '(': ')', '{': '}', '[': ']' };
const INVOKE_SERVICE_PREFIX = /wire\s*\.\s*invokeService\s*\(/y;
const tsTranspiler = new Bun.Transpiler({ loader: 'ts', deadCodeElimination: false });

/** Advance past a string, template literal or comment starting at `start`, or return -1. */
function skipNonCode(source: string, start: number): number {
  const ch = source[start];
  const next = source[start + 1];
  if (ch === '/' && next === '/') {
    const end = source.indexOf('\n', start + 2);
    return end === -1 ? source.length : end + 1;
  }
  if (ch === '/' && next === '*') {
    const end = source.indexOf('*/', start + 2);
    if (end === -1)
      throw new Error('Unterminated block comment in README TypeScript block');
    return end + 2;
  }
  if (ch === "'" || ch === '"') {
    for (let i = start + 1; i < source.length; i++) {
      if (source[i] === '\\') {
        i++;
        continue;
      }
      if (source[i] === ch) return i + 1;
    }
    throw new Error('Unterminated string literal in README TypeScript block');
  }
  if (ch === '`') {
    for (let i = start + 1; i < source.length; i++) {
      if (source[i] === '\\') {
        i++;
        continue;
      }
      if (source[i] === '`') return i + 1;
      if (source[i] === '$' && source[i + 1] === '{')
        i = scanBalanced(source, i + 1).end - 1;
    }
    throw new Error('Unterminated template literal in README TypeScript block');
  }
  return -1;
}

/** Scan balanced delimiters from `openIndex`; returns the index after the closer and first top-level comma. */
function scanBalanced(
  source: string,
  openIndex: number,
): { end: number; firstComma?: number } {
  const firstCloser = CLOSERS[source[openIndex] ?? ''];
  if (firstCloser === undefined) throw new Error(`Expected opener at index ${openIndex}`);
  const stack = [firstCloser];
  let firstComma: number | undefined;
  for (let i = openIndex + 1; i < source.length; i++) {
    const skipped = skipNonCode(source, i);
    if (skipped !== -1) {
      i = skipped - 1;
      continue;
    }
    const ch = source[i] ?? '';
    if (stack.length === 1 && ch === ',' && firstComma === undefined) {
      firstComma = i;
      continue;
    }
    const closer = CLOSERS[ch];
    if (closer !== undefined) {
      stack.push(closer);
    } else if (ch === ')' || ch === '}' || ch === ']') {
      const expected = stack.pop();
      if (expected !== ch)
        throw new Error(`Mismatched delimiter ${ch}, expected ${expected ?? 'none'}`);
      if (stack.length === 0) return { end: i + 1, firstComma };
    }
  }
  throw new Error('Unbalanced delimiter in README TypeScript block');
}

/** Extract every `wire.invokeService(...)` argument object from all fenced `ts` blocks in markdown. */
function extractInvokeServiceCalls(markdown: string): ServiceCall[] {
  const calls: ServiceCall[] = [];
  for (const block of fencedBlocks(markdown)) {
    if (block.lang !== 'ts') continue;
    const source = block.body;
    for (let i = 0; i < source.length; i++) {
      const skipped = skipNonCode(source, i);
      if (skipped !== -1) {
        i = skipped - 1;
        continue;
      }
      if (i > 0 && /[A-Za-z0-9_$.]/.test(source[i - 1] ?? '')) continue;
      INVOKE_SERVICE_PREFIX.lastIndex = i;
      const match = INVOKE_SERVICE_PREFIX.exec(source);
      if (match === null) continue;
      const openParenIndex = i + match[0].length - 1;
      const { end, firstComma } = scanBalanced(source, openParenIndex);
      const firstArg = source.slice(openParenIndex + 1, firstComma ?? end - 1).trim();
      if (firstArg === '')
        throw new Error('Empty wire.invokeService() argument in README TypeScript block');
      calls.push(evaluateServiceCallArgument(firstArg));
      i = end - 1;
    }
  }
  return calls;
}

function evaluateServiceCallArgument(expression: string): ServiceCall {
  try {
    const js = tsTranspiler.transformSync(
      `globalThis.__invokeServiceArg = (\n${expression}\n);\n`,
    );
    const sandbox: Record<string, unknown> = {};
    runInNewContext(js, sandbox);
    return ServiceCallSchema.parse(sandbox.__invokeServiceArg);
  } catch (error) {
    throw new Error(
      `Could not evaluate README wire.invokeService(...) argument:\n${expression}`,
      {
        cause: error,
      },
    );
  }
}

type ExampleCatalogStand = {
  readonly wire: WireClient;
  dispatches(): number;
  callers(): ReadonlyArray<string | undefined>;
};

async function withExampleCatalogStand<T>(
  run: (stand: ExampleCatalogStand) => Promise<T>,
): Promise<T> {
  // mkdtemp creates a private 0700 directory so the 0600 owner socket is isolated from other users.
  const dir = await mkdtemp('/tmp/wire-readme-');
  const agents: AgentHandle[] = [];
  let broker: BrokerHandle | undefined;
  let owner: ReturnType<typeof Bun.serve> | undefined;
  let wire: WireClient | undefined;
  let dispatches = 0;
  const callers: Array<string | undefined> = [];
  try {
    const handler = createExampleCatalogHandler((caller) => {
      callers.push(caller);
    });
    const ingress = createServiceIngress({
      descriptor,
      handler: (request) => {
        dispatches++;
        return handler(request);
      },
    });
    const ownerSocketPath = `${dir}/owner.sock`;
    // A socket takes the process umask at bind, so bindUnixSocket creates it with mode 0600 atomically.
    owner = bindUnixSocket({ path: ownerSocketPath, mode: 0o600 }, (unix) =>
      Bun.serve({ unix, fetch: ingress }),
    );
    const descriptorPath = `${dir}/descriptor.json`;
    await writeFile(descriptorPath, `${JSON.stringify(descriptor, null, 2)}\n`);
    const token = crypto.randomUUID() + crypto.randomUUID();
    const grant: ServiceGrant = {
      caller: 'reader',
      target: 'worker',
      service: descriptor.service,
      scope: { kind: 'service-read' },
    };
    const port = freePort();
    broker = await startBroker(
      brokerConfig(
        { reader: token, worker: token },
        {
          host: '127.0.0.1',
          port,
          serviceGrants: [grant],
          auditPath: `${dir}/broker.jsonl`,
        },
      ),
    );
    const worker = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'worker',
        brokers: brokerLane(port, token),
        agentSocket: `${dir}/worker.sock`,
        services: {
          grants: [grant],
          bindings: [
            {
              service: descriptor.service,
              descriptorPath,
              socketPath: ownerSocketPath,
              endpointPath: '/invoke',
              maxInflight: 2,
              limits: { requestBytes: 1024, responseBytes: 4096, timeoutMs: 2000 },
            },
          ],
        },
      }),
    );
    agents.push(worker);
    const readerSocketPath = `${dir}/reader.sock`;
    const reader = await startAgent(
      NodeConfigSchema.parse({
        nodeId: 'reader',
        brokers: brokerLane(port, token),
        agentSocket: readerSocketPath,
      }),
    );
    agents.push(reader);
    await waitConnected(worker, reader);
    wire = createWireClient({ socketPath: readerSocketPath });
    return await run({
      wire,
      dispatches: () => dispatches,
      callers: () => callers,
    });
  } finally {
    wire?.close();
    for (const agent of agents.reverse()) await agent.stop();
    if (broker !== undefined) await broker.stop();
    owner?.stop(true);
    await rm(dir, { recursive: true, force: true });
  }
}

class ReadmeInvokeVerificationError extends Error {
  constructor(
    message: string,
    readonly outcome: ServiceOutcome,
  ) {
    super(message);
  }
}

type VerifiedReadmeInvoke = {
  call: ServiceCall;
  outcome: Extract<ServiceOutcome, { status: 'response' }>;
};

const EXPECTED_CATALOG_ITEM = { key: 'example', value: 'synthetic example' } as const;

async function verifyReadmeInvokeCalls(
  stand: ExampleCatalogStand,
  markdown: string,
): Promise<{ calls: VerifiedReadmeInvoke[]; dispatches: number }> {
  const extracted = extractInvokeServiceCalls(markdown);
  if (extracted.length === 0)
    throw new Error(
      'Expected at least one wire.invokeService(...) call in README TypeScript blocks',
    );
  const dispatchesBefore = stand.dispatches();
  const verified: VerifiedReadmeInvoke[] = [];
  for (const [index, call] of extracted.entries()) {
    const before = stand.dispatches();
    const { outcome } = await stand.wire.invokeService(call);
    const label = `README wire.invokeService #${index + 1}`;
    const failInvoke = (detail: string) =>
      new ReadmeInvokeVerificationError(`${label} ${detail}`, outcome);
    if (outcome.status !== 'response')
      throw failInvoke(`failed with ${outcome.code} (${outcome.delivery})`);
    if (outcome.delivery !== 'received' || outcome.httpStatus !== 200)
      throw failInvoke(`returned HTTP ${outcome.httpStatus}: ${outcome.payload}`);
    let parsed: unknown;
    try {
      parsed = JSON.parse(outcome.payload);
    } catch {
      throw failInvoke(`returned non-JSON payload: ${outcome.payload}`);
    }
    if (!Bun.deepEquals(parsed, EXPECTED_CATALOG_ITEM, true))
      throw failInvoke(`returned unexpected payload: ${outcome.payload}`);
    if (stand.dispatches() !== before + 1)
      throw failInvoke(
        `expected 1 owner dispatch, observed ${stand.dispatches() - before}`,
      );
    verified.push({ call, outcome });
  }
  return { calls: verified, dispatches: stand.dispatches() - dispatchesBefore };
}

test('README wire.invokeService examples succeed through the SDK, broker and example owner contract', async () => {
  await withExampleCatalogStand(async (stand) => {
    let totalExpectedCalls = 0;
    for (const path of ['README.md', 'packages/client/README.md']) {
      const markdown = readFileSync(resolve(root, path), 'utf8');
      const verified = await verifyReadmeInvokeCalls(stand, markdown);
      expect(verified.calls.length).toBeGreaterThanOrEqual(1);
      expect(verified.dispatches).toBe(verified.calls.length);
      for (const { outcome } of verified.calls) {
        expect(outcome.status).toBe('response');
        expect(outcome.delivery).toBe('received');
        expect(outcome.httpStatus).toBe(200);
        expect(JSON.parse(outcome.payload)).toEqual({
          key: 'example',
          value: 'synthetic example',
        });
      }
      totalExpectedCalls += verified.calls.length;
    }
    expect(stand.dispatches()).toBe(totalExpectedCalls);
    expect(stand.callers()).toEqual(Array(totalExpectedCalls).fill('reader'));
  });
});

test('an out-of-contract README invokeService payload fails live verification with HTTP 400 VALIDATION_ERROR', async () => {
  await withExampleCatalogStand(async (stand) => {
    const invalidReadme = [
      '```ts',
      "import { createWireClient, defaultWireSocketPath } from '@stitchwire/client';",
      '// Comment containing wire.invokeService({ ignored: true }) must not be extracted.',
      'using wire = createWireClient({ socketPath: defaultWireSocketPath() });',
      'const result = await wire.invokeService({',
      "  to: 'worker',",
      "  service: 'example.catalog',",
      "  revision: '1',",
      "  operation: 'lookup',",
      "  payload: JSON.stringify({ key: 'alpha' }),",
      '  timeoutMs: 2_000,',
      '});',
      '```',
    ].join('\n');
    let failure: unknown;
    try {
      await verifyReadmeInvokeCalls(stand, invalidReadme);
    } catch (error) {
      failure = error;
    }
    expect(failure).toBeInstanceOf(ReadmeInvokeVerificationError);
    if (!(failure instanceof ReadmeInvokeVerificationError))
      throw new Error('expected verification error');
    expect(failure.outcome.status).toBe('response');
    if (failure.outcome.status !== 'response')
      throw new Error('expected HTTP response outcome');
    expect(failure.outcome.delivery).toBe('received');
    expect(failure.outcome.httpStatus).toBe(400);
    expect(JSON.parse(failure.outcome.payload)).toMatchObject({
      error: { code: 'VALIDATION_ERROR' },
    });
    // The call reached the owner ingress and failed StitchKit schema validation before entering lookup().
    expect(stand.dispatches()).toBe(1);
    expect(stand.callers()).toEqual([]);
  });
});
