/**
 * Compatible rolling-upgrade smoke probe: verifies that a broker and agent on different releases
 * sharing a supported wire protocol version stay connected, run RPC end-to-end, report honest
 * `behind` standing on broker `/health`, and deliver the broker's release via `broker:welcome`.
 */

import { join } from 'node:path';
import { z } from 'zod';
import { ProtocolWindowReaderSchema } from '../../packages/contracts/src/protocol/protocol-version.ts';
import { behindBy } from '../../packages/contracts/src/protocol/release.ts';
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
import { refusedPair } from './pairs.ts';

const CompatibleDoorStatusSchema = z.looseObject({
  connected: z.boolean(),
  release: z
    .looseObject({
      current: z.string().nullable(),
      latest: z.string().nullable(),
      ok: z.boolean(),
    })
    .optional(),
});

const CompatibleBrokerHealthSchema = z.looseObject({
  brokerVersion: z.string(),
  protocol: ProtocolWindowReaderSchema,
  nodes: z.array(
    z.looseObject({
      nodeId: z.string(),
      online: z.boolean(),
      version: z.string().nullable(),
      behind: z.enum(['patch', 'minor', 'major']).nullable(),
    }),
  ),
});

export async function compatiblePair(
  binaries: BinaryPair,
  root: string,
  brokerBinary: string,
  peerBinary: string,
  marker: string,
  options: { observationWindowMs?: number } = {},
): Promise<void> {
  if (binaries.candidate === binaries.rollback || brokerBinary === peerBinary) {
    throw new Error('compatible rolling-upgrade probe used one binary twice');
  }
  const [brokerVersion, peerVersion] = await Promise.all([
    version(brokerBinary),
    version(peerBinary),
  ]);
  if (brokerVersion === peerVersion) {
    throw new Error(
      `${marker}: compatible rolling-upgrade probe received identical versions (${brokerVersion})`,
    );
  }

  const windowMs = options.observationWindowMs ?? 6_000;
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
    capabilities: { caller: [{ operation: 'peer', targets: ['executor'] }] },
    commandGrants: [{ caller: 'caller', targets: ['executor'], command: 'echo' }],
    auditPath: join(root, `${marker}-audit.jsonl`),
  });
  const lane = (secret: string) => ({
    brokers: [{ id: 'primary', url: `http://127.0.0.1:${port}`, token: secret }],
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
    allow: { echo: { ...ECHO_PROFILE, env: ECHO_ENV } },
    agentSocket: executorSocket,
  });

  const broker = start(`${marker}-broker`, brokerBinary, [
    'broker',
    '--config',
    brokerPath,
  ]);
  let caller: Running | undefined;
  let executor: Running | undefined;
  try {
    await waitBroker(port);
    caller = start(`${marker}-caller`, brokerBinary, ['agent', '--config', callerPath]);
    executor = start(`${marker}-executor`, peerBinary, [
      'agent',
      '--config',
      executorPath,
    ]);
    await waitAgent(callerSocket);
    const peerConnected = await until(
      async () => {
        try {
          const door = CompatibleDoorStatusSchema.parse(
            await localJson(executorSocket, '/status'),
          );
          return door.connected;
        } catch {
          return false;
        }
      },
      windowMs,
      50,
    );
    if (!peerConnected) {
      throw new Error(
        `${marker}: mixed-release peer did not connect within ${windowMs}ms`,
      );
    }

    const response = await fetch(`http://127.0.0.1:${port}/health`);
    if (!response.ok)
      throw new Error(`${marker}: broker /health returned HTTP ${response.status}`);
    const health = CompatibleBrokerHealthSchema.parse(await response.json());
    const executorRow = health.nodes.find((node) => node.nodeId === 'executor');
    const expectedBehind = behindBy(peerVersion, brokerVersion);
    if (
      executorRow === undefined ||
      !executorRow.online ||
      executorRow.version !== peerVersion ||
      executorRow.behind !== expectedBehind
    ) {
      throw new Error(
        `${marker}: broker /health reported unexpected rolling-upgrade standing for executor (${JSON.stringify(executorRow)}, expected online=true, version=${peerVersion}, behind=${String(expectedBehind)})`,
      );
    }

    const welcomeObserved = await until(
      async () => {
        const door = CompatibleDoorStatusSchema.parse(
          await localJson(executorSocket, '/status'),
        );
        return (
          door.connected &&
          door.release?.ok === true &&
          door.release.latest === brokerVersion
        );
      },
      windowMs,
      50,
    );
    if (!welcomeObserved) {
      const door = CompatibleDoorStatusSchema.parse(
        await localJson(executorSocket, '/status'),
      );
      throw new Error(
        `${marker}: mixed-release agent did not confirm brokerVersion=${brokerVersion} via broker:welcome (${JSON.stringify(door.release)})`,
      );
    }

    await rpc(callerSocket, 'executor', marker);
  } finally {
    await Promise.all([
      caller ? stop(caller) : undefined,
      executor ? stop(executor) : undefined,
    ]);
    await stop(broker);
  }
}

/** Verifies both rolling-upgrade directions when candidate and rollback share a wire protocol. */
export async function rollingUpgradePair(
  binaries: BinaryPair,
  root: string,
): Promise<void> {
  await compatiblePair(
    binaries,
    root,
    binaries.candidate,
    binaries.rollback,
    'rolling-new-broker-old-agent',
  );
  await compatiblePair(
    binaries,
    root,
    binaries.rollback,
    binaries.candidate,
    'rolling-old-broker-new-agent',
  );
}

/**
 * Verifies a release that raises the wire protocol while its broker still admits the predecessor: the
 * new broker serves an old agent, and the old broker refuses a new agent for its protocol by name.
 * That refusal is why brokers go first on the way up and last on the way back.
 */
export async function brokersFirstPair(
  binaries: BinaryPair,
  root: string,
): Promise<void> {
  await compatiblePair(
    binaries,
    root,
    binaries.candidate,
    binaries.rollback,
    'rolling-new-broker-old-agent',
  );
  await refusedPair(
    binaries,
    root,
    binaries.rollback,
    binaries.rollback,
    binaries.candidate,
    'refused-old-broker-new-agent',
  );
}
