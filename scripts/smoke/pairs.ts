/**
 * Scenarios of one broker and two nodes whose wire protocols are incompatible or whose executables
 * are the rollback's: a peer outside the broker's admitted protocol window (including an unversioned
 * predecessor) must be refused explicitly, and the release it replaces must still run cleanly if the
 * fleet has to go back.
 */

import { chmodSync, copyFileSync, existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { DiagnosticJournalFrameSchema } from 'stitchkit/application';
import { z } from 'zod';
import { isProtocolMismatchDetail } from '../../packages/contracts/src/protocol/protocol-version.ts';
import { sha256 } from '../../packages/runtime/src/config/io.ts';
import { freePort, until } from '../../test/support.ts';
import { rpc } from './door-probes.ts';
import {
  type BinaryPair,
  ECHO_ENV,
  ECHO_PROFILE,
  localJson,
  type Running,
  start,
  stop,
  token,
  version,
  waitAgent,
  waitBroker,
  writeConfig,
} from './harness.ts';

/**
 * Default ceiling to observe version refusal on both the executor's Unix door and the broker's
 * `/health` roster. Refusal settles as soon as both appear; the window is only a ceiling for
 * missing or non-version failures.
 */
const DEFAULT_REFUSAL_OBSERVATION_MS = 6_000;
/** Poll cadence for the mixed-version observation loop; crisp enough for local loopback without spinning. */
const REFUSAL_POLL_MS = 50;

/** Tolerant door `/status` probe so both candidate and rollback agents decode without version coupling. */
const RefusedDoorStatusSchema = z.looseObject({
  connected: z.boolean(),
  lanes: z
    .array(
      z.looseObject({
        connected: z.boolean(),
        lastFailure: z
          .looseObject({
            at: z.string(),
            reason: z.string(),
            refused: z.boolean(),
          })
          .nullable()
          .optional(),
      }),
    )
    .optional(),
});
type RefusedDoorStatus = z.infer<typeof RefusedDoorStatusSchema>;

/** Tolerant broker `/health` roster probe for stranded version sightings. */
const BrokerHealthNodesSchema = z.looseObject({
  nodes: z.array(
    z.looseObject({
      nodeId: z.string(),
      online: z.boolean(),
      version: z.string().nullable(),
      versionSeenAt: z.string().nullable(),
    }),
  ),
});
type BrokerHealthNode = z.infer<typeof BrokerHealthNodesSchema>['nodes'][number];

/** Audit records relevant to connection admission and handshake refusal for one node. */
const AuditConnectionEventSchema = z.discriminatedUnion('kind', [
  z.looseObject({ kind: z.literal('connect'), nodeId: z.string() }),
  z.looseObject({
    kind: z.literal('connect-refused'),
    nodeId: z.string(),
    detail: z.string(),
  }),
]);
type AuditConnectionEvent = z.infer<typeof AuditConnectionEventSchema>;

export interface RefusedPairOptions {
  /** Bounded observation ceiling (ms) for refusal evidence on door and broker `/health`. */
  observationWindowMs?: number;
}

async function brokerExecutorHealth(port: number): Promise<BrokerHealthNode | null> {
  const response = await fetch(`http://127.0.0.1:${port}/health`);
  if (!response.ok) throw new Error(`broker /health returned HTTP ${response.status}`);
  const health = BrokerHealthNodesSchema.parse(await response.json());
  return health.nodes.find((node) => node.nodeId === 'executor') ?? null;
}

function readConnectionAudit(
  path: string,
  nodeId: string,
  marker: string,
): AuditConnectionEvent[] {
  if (!existsSync(path)) {
    throw new Error(`${marker}: broker audit journal was not written at ${path}`);
  }
  const text = readFileSync(path, 'utf8');
  return text
    .split('\n')
    .filter((line) => line.trim().length > 0)
    .flatMap((line) => {
      const event = DiagnosticJournalFrameSchema.parse(JSON.parse(line)).event;
      const parsed = AuditConnectionEventSchema.safeParse(event);
      return parsed.success && parsed.data.nodeId === nodeId ? [parsed.data] : [];
    });
}

interface RefusalEvidenceInput {
  marker: string;
  brokerVersion: string;
  oddVersion: string;
  admitted: boolean;
  doorStatus: RefusedDoorStatus | null;
  doorError: unknown;
  executorHealth: BrokerHealthNode | null;
  auditEvents: readonly AuditConnectionEvent[];
}

function verifyRefusalEvidence(input: RefusalEvidenceInput): void {
  const {
    marker,
    brokerVersion,
    oddVersion,
    admitted,
    doorStatus,
    doorError,
    executorHealth,
    auditEvents,
  } = input;
  if (admitted || auditEvents.some((event) => event.kind === 'connect')) {
    throw new Error(`${marker}: a node on the other wire protocol was admitted`);
  }

  const refusals = auditEvents.filter(
    (event): event is Extract<AuditConnectionEvent, { kind: 'connect-refused' }> =>
      event.kind === 'connect-refused',
  );
  const lastFailure = doorStatus?.lanes?.[0]?.lastFailure ?? null;

  if (refusals.length === 0) {
    if (doorStatus === null) {
      const cause = doorError === null ? '' : ` (${String(doorError)})`;
      throw new Error(
        `${marker}: executor door never answered /status and no connection attempt reached the broker${cause}`,
      );
    }
    if (lastFailure === null) {
      throw new Error(
        `${marker}: no connection attempt reached the broker for executor (door reported no lane failure)`,
      );
    }
    if (!lastFailure.refused) {
      throw new Error(
        `${marker}: executor experienced an ordinary network/transport failure rather than protocol version refusal (${lastFailure.reason})`,
      );
    }
    throw new Error(
      `${marker}: executor door claimed handshake refusal (${lastFailure.reason}), but no connection attempt reached the broker`,
    );
  }

  const hasVersionRefusal = refusals.some((event) =>
    isProtocolMismatchDetail(event.detail, oddVersion, brokerVersion),
  );
  if (!hasVersionRefusal) {
    const details = [...new Set(refusals.map((event) => event.detail))].join('; ');
    throw new Error(
      `${marker}: broker recorded a non-version refusal for executor (${details}); expected protocol refusal for ${oddVersion} against broker ${brokerVersion}`,
    );
  }

  const healthStranded =
    executorHealth !== null &&
    !executorHealth.online &&
    executorHealth.version === oddVersion &&
    executorHealth.versionSeenAt !== null;
  if (!healthStranded) {
    const observed =
      executorHealth === null
        ? 'missing executor row'
        : `online=${String(executorHealth.online)}, version=${executorHealth.version ?? 'null'}, versionSeenAt=${executorHealth.versionSeenAt ?? 'null'}`;
    throw new Error(
      `${marker}: broker /health did not record executor stranded at ${oddVersion} (${observed})`,
    );
  }

  if (doorStatus === null || doorError !== null) {
    const cause = doorError === null ? '' : ` (${String(doorError)})`;
    throw new Error(`${marker}: refused executor door did not answer /status${cause}`);
  }
  if (doorStatus.connected || doorStatus.lanes?.some((lane) => lane.connected) === true) {
    throw new Error(`${marker}: refused node reported itself connected`);
  }
  if (lastFailure === null || !lastFailure.refused) {
    throw new Error(
      `${marker}: broker refused executor for version mismatch, but executor door did not report lanes[0].lastFailure.refused === true (observed ${JSON.stringify(lastFailure)})`,
    );
  }
}

export async function refusedPair(
  binaries: BinaryPair,
  root: string,
  brokerBinary: string,
  matchingBinary: string,
  oddBinary: string,
  marker: string,
  options: RefusedPairOptions = {},
): Promise<void> {
  if (binaries.candidate === binaries.rollback || brokerBinary === oddBinary) {
    throw new Error('mixed-version probe used one binary twice');
  }
  const [brokerVersion, oddVersion] = await Promise.all([
    version(brokerBinary),
    version(oddBinary),
  ]);
  if (brokerVersion === oddVersion) {
    throw new Error(
      `${marker}: mixed-version probe received identical versions (${brokerVersion}) for broker and executor`,
    );
  }

  const observationWindowMs =
    options.observationWindowMs ?? DEFAULT_REFUSAL_OBSERVATION_MS;
  const port = freePort();
  const callerToken = token();
  const executorToken = token();
  const brokerPath = join(root, `${marker}-broker.json`);
  const callerPath = join(root, `${marker}-caller.json`);
  const executorPath = join(root, `${marker}-executor.json`);
  const callerSocket = join(root, `${marker}-caller.sock`);
  const executorSocket = join(root, `${marker}-executor.sock`);
  const auditPath = join(root, `${marker}-audit.jsonl`);
  await writeConfig(brokerPath, {
    host: '127.0.0.1',
    port,
    nodes: [
      { id: 'caller', tokenSha256s: [sha256(callerToken)] },
      { id: 'executor', tokenSha256s: [sha256(executorToken)] },
    ],
    capabilities: { caller: [{ operation: 'peer', targets: ['executor'] }] },
    commandGrants: [{ caller: 'caller', targets: ['executor'], command: 'echo' }],
    auditPath,
  });
  const lane = (token: string) => ({
    brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }],
    serves: true,
    defaultTimeoutMs: 3_000,
  });
  await writeConfig(callerPath, {
    ...lane(callerToken),
    nodeId: 'caller',
    allow: {},
    agentSocket: callerSocket,
  });
  await writeConfig(executorPath, {
    ...lane(executorToken),
    nodeId: 'executor',
    allow: {
      echo: { ...ECHO_PROFILE, env: ECHO_ENV },
    },
    agentSocket: executorSocket,
  });

  let doorStatus: RefusedDoorStatus | null = null;
  let doorError: unknown = null;
  let executorHealth: BrokerHealthNode | null = null;
  let admitted = false;

  const broker = start(`${marker}-broker`, brokerBinary, [
    'broker',
    '--config',
    brokerPath,
  ]);
  let matching: Running | undefined;
  let odd: Running | undefined;
  try {
    await waitBroker(port);
    // Start both nodes only after the broker listens so the executor's first dial hits the real gate.
    matching = start(`${marker}-caller`, matchingBinary, [
      'agent',
      '--config',
      callerPath,
    ]);
    odd = start(`${marker}-executor`, oddBinary, ['agent', '--config', executorPath]);
    // The control: same protocol on both ends must connect, or the refusal below proves nothing.
    await waitAgent(callerSocket);

    await until(
      async () => {
        let doorReachableNow = false;
        try {
          const raw = await localJson(executorSocket, '/status');
          doorStatus = RefusedDoorStatusSchema.parse(raw);
          doorError = null;
          doorReachableNow = true;
        } catch (error) {
          if (error instanceof z.ZodError) throw error;
          doorStatus = null;
          doorError = error;
        }

        if (
          doorStatus !== null &&
          (doorStatus.connected ||
            doorStatus.lanes?.some((lane) => lane.connected) === true)
        ) {
          admitted = true;
          return true;
        }

        const node = await brokerExecutorHealth(port);
        executorHealth = node;
        if (node?.online === true) {
          admitted = true;
          return true;
        }

        // The door is the operator's window: both live door refusal and broker stranded sighting must agree.
        const doorRefused =
          doorReachableNow &&
          doorStatus !== null &&
          !doorStatus.connected &&
          doorStatus.lanes?.[0]?.lastFailure?.refused === true;
        const healthStranded =
          node !== null &&
          !node.online &&
          node.version === oddVersion &&
          node.versionSeenAt !== null;

        return doorRefused && healthStranded;
      },
      observationWindowMs,
      REFUSAL_POLL_MS,
    );
  } finally {
    await Promise.all([
      matching ? stop(matching) : undefined,
      odd ? stop(odd) : undefined,
    ]);
    // Stop broker completely before reading `auditPath` so DiagnosticJournal flushes and closes it.
    await stop(broker);
  }

  if (admitted) {
    throw new Error(`${marker}: a node on the other wire protocol was admitted`);
  }

  const auditEvents = readConnectionAudit(auditPath, 'executor', marker);
  verifyRefusalEvidence({
    marker,
    brokerVersion,
    oddVersion,
    admitted,
    doorStatus,
    doorError,
    executorHealth,
    auditEvents,
  });
}

export async function rollbackPair(
  binaries: BinaryPair,
  root: string,
  brokerBinary: string,
  callerBinary: string,
  executorBinary: string,
  marker: string,
  probe: (
    callerSocket: string,
    target: string,
    marker: string,
    context: { port: number; executorSocket: string },
  ) => Promise<void> = rpc,
): Promise<void> {
  const port = freePort();
  const callerToken = token();
  const executorToken = token();
  const brokerPath = join(root, `${marker}-broker.json`);
  const callerPath = join(root, `${marker}-caller.json`);
  const executorPath = join(root, `${marker}-executor.json`);
  const callerSocket = join(root, `${marker}-caller.sock`);
  const executorSocket = join(root, `${marker}-executor.sock`);
  await writeConfig(brokerPath, {
    host: '127.0.0.1',
    port,
    nodes: [
      { id: 'caller', tokenSha256s: [sha256(callerToken)] },
      { id: 'executor', tokenSha256s: [sha256(executorToken)] },
    ],
    // The config shape here follows the ROLLBACK BINARY, not this file's own age. When the previous
    // release predates a config change the shape must be the old one; when it does not, the new
    // one. Nothing enforces that pairing — it broke silently the first time the rollback binary moved
    // past a config change, and the symptom was a broker that never became healthy.
    capabilities: { caller: [{ operation: 'peer', targets: ['executor'] }] },
    commandGrants: [{ caller: 'caller', targets: ['executor'], command: 'echo' }],
    auditPath: join(root, `${marker}-audit.jsonl`),
  });
  const lane = (token: string) => ({
    brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token }],
    serves: true,
    defaultTimeoutMs: 3_000,
  });
  await writeConfig(callerPath, {
    ...lane(callerToken),
    nodeId: 'caller',
    allow: {},
    agentSocket: callerSocket,
  });
  await writeConfig(executorPath, {
    ...lane(executorToken),
    nodeId: 'executor',
    allow: {
      echo: ECHO_PROFILE,
    },
    agentSocket: executorSocket,
  });
  const useSavedCopy = marker === 'rollback-command';
  const saved = (path: string): string => {
    if (!useSavedCopy) return path;
    const copy = `${path}.saved`;
    copyFileSync(path, copy);
    chmodSync(copy, 0o600);
    return copy;
  };
  const brokerRunPath = saved(brokerPath);
  const callerRunPath = saved(callerPath);
  const executorRunPath = saved(executorPath);
  // The sentinel this scenario lacked. Its config shape has to match the era of the binary it
  // runs, and that pairing is written by hand — so when the previous release moved past a config
  // change, the fixture kept feeding the old shape and the only symptom was «the broker never
  // became healthy», twenty lines away from the cause. Asking the binary itself costs one spawn
  // and answers in its own words.
  for (const [role, binary, config] of [
    ['broker', brokerBinary, brokerRunPath],
    ['caller', callerBinary, callerRunPath],
    ['executor', executorBinary, executorRunPath],
  ] as const) {
    const kind = role === 'broker' ? 'broker' : 'node';
    const check = Bun.spawn([binary, 'config', 'validate', kind, config], {
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const detail = `${await new Response(check.stdout).text()}${await new Response(check.stderr).text()}`;
    if ((await check.exited) !== 0) {
      throw new Error(
        `${marker}: ${binary} refuses this scenario's ${kind} config — the fixture is written for a ` +
          `different release's config shape than the binary it runs.\n${detail.trim()}`,
      );
    }
  }
  const broker = start(`${marker}-broker`, brokerBinary, [
    'broker',
    '--config',
    brokerRunPath,
  ]);
  const caller = start(`${marker}-caller`, callerBinary, [
    'agent',
    '--config',
    callerRunPath,
  ]);
  const executor = start(`${marker}-executor`, executorBinary, [
    'agent',
    '--config',
    executorRunPath,
  ]);
  try {
    await waitBroker(port);
    await Promise.all([waitAgent(callerSocket), waitAgent(executorSocket)]);
    await probe(callerSocket, 'executor', marker, { port, executorSocket });
  } finally {
    await Promise.all([stop(caller), stop(executor)]);
    await stop(broker);
  }
  if (binaries.candidate === binaries.rollback)
    throw new Error('mixed-version probe used one binary twice');
}

/**
 * The incompatible-protocol assertion, used when candidate and rollback do not share a wire
 * protocol (for example, an unversioned predecessor or a protocol window bump).
 *
 * Compatible `N` / `N-1` releases are exercised by `rollingUpgradePair` instead. When a pair IS
 * incompatible, the mismatch must present itself explicitly at the gate rather than silently
 * failing or admitting a mismatched peer:
 *  - the broker is healthy and its OWN-protocol node connects, so a failure below is the mismatch
 *    and not a broken harness;
 *  - the broker refuses the incompatible node specifically for its wire protocol — proven by both a
 *    `connect-refused` record matching `isProtocolMismatchDetail` in `audit.jsonl` and a stranded
 *    sighting in `/health` (`online: false`, `version`, non-null `versionSeenAt`), not mere absence
 *    of traffic;
 *  - that node never connects and its local door stays open reporting `connected: false` with
 *    `lanes[0].lastFailure.refused === true` — the difference between a node that reports its
 *    refusal and one that hangs, never dials, or hits a transport error.
 */
async function mismatchRefused(
  binaries: BinaryPair,
  root: string,
  brokerBinary: string,
  oddBinary: string,
  marker: string,
): Promise<void> {
  await refusedPair(binaries, root, brokerBinary, brokerBinary, oddBinary, marker);
}

/**
 * The half-finished rollout, which is the realistic one: brokers moved, a node was missed. The
 * mirror case adds nothing — the check is symmetric by construction, since one gate decides it.
 */
export async function halfFinishedRollout(
  binaries: BinaryPair,
  root: string,
): Promise<void> {
  await mismatchRefused(
    binaries,
    root,
    binaries.candidate,
    binaries.rollback,
    'half-finished-rollout',
  );
}
