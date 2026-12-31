import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { bindUnixSocket } from 'stitchkit/files';
import { renderUnicodeCompact } from 'uqr';
import {
  createWireClient,
  parseServiceDeclaration,
} from '../../packages/client/src/index.ts';
import { createServiceIngress, serviceCaller } from '../../packages/client/src/server.ts';
import { createOwnCertificate } from '../../packages/runtime/src/broker/own-certificate.ts';
import { startBroker } from '../../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../../packages/runtime/src/config/broker.ts';
import { sha256 } from '../../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../../packages/runtime/src/config/node.ts';
import { startAgent } from '../../packages/runtime/src/node/agent-application.ts';

const limits = { requestBytes: 1024, responseBytes: 65_536, timeoutMs: 5_000 };
const descriptor = {
  service: 'example.clock',
  revision: '1',
  maxInflight: 4,
  operations: [
    {
      id: 'now',
      path: '/now',
      effect: 'read' as const,
      limits,
      response: { kind: 'unary' as const },
    },
    {
      id: 'ticks',
      path: '/ticks',
      effect: 'read' as const,
      limits,
      response: { kind: 'stream' as const, lifetimeMs: 600_000, idleTimeoutMs: 0 },
    },
  ],
};

/** The service a phone finds when no declaration is given: the time, once and every second. */
async function clock(root: string): Promise<{ declaration: string; stop: () => void }> {
  const socketPath = join(root, 'clock.sock');
  const descriptorPath = join(root, 'clock.descriptor.json');
  const declaration = join(root, 'clock.json');
  const line = () => `${JSON.stringify({ now: new Date().toISOString() })}\n`;
  const ingress = createServiceIngress({
    descriptor,
    handler: (request) => {
      const caller = serviceCaller({ req: request });
      console.log(`[clock] ${caller?.operation} asked by ${caller?.caller}`);
      if (caller?.operation === 'now') return Promise.resolve(new Response(line()));
      let timer: ReturnType<typeof setInterval>;
      const body = new ReadableStream<string>({
        start(controller) {
          controller.enqueue(line());
          timer = setInterval(() => controller.enqueue(line()), 1_000);
        },
        cancel: () => clearInterval(timer),
      });
      return Promise.resolve(new Response(body.pipeThrough(new TextEncoderStream())));
    },
  });
  const server = bindUnixSocket({ path: socketPath, mode: 0o600 }, (unix) =>
    Bun.serve({ unix, idleTimeout: 0, fetch: (request) => ingress(request) }),
  );
  await writeFile(descriptorPath, JSON.stringify(descriptor));
  await writeFile(
    declaration,
    JSON.stringify({
      binding: {
        service: descriptor.service,
        descriptorPath,
        socketPath,
        endpointPath: '/invoke',
        maxInflight: 4,
        limits,
        streamLimits: { responseBytes: 1_048_576, lifetimeMs: 600_000 },
      },
      callers: [],
      devices: [{ kind: 'service-read' }],
    }),
  );
  return { declaration, stop: () => server.stop(true) };
}

/** The namespace each declared service needs, and a word about one that no device could call. */
async function namespaces(declarations: readonly string[]): Promise<string[]> {
  const found = new Set<string>();
  for (const path of declarations) {
    const read = parseServiceDeclaration(JSON.parse(await readFile(path, 'utf8')));
    if (!read.ok) throw new Error(`${path}: ${read.detail}`);
    const { service } = read.value.binding;
    if (read.value.devices === undefined)
      console.error(
        `${service} has no "devices" in ${path}: a phone will be refused there`,
      );
    found.add(`${service.split('.')[0]}.`);
  }
  return [...found];
}

export async function startDeviceExample(
  options: { declarations?: string[]; host?: string; port?: number; url?: string } = {},
) {
  const root = await mkdtemp(join(tmpdir(), 'wire-device-example-'));
  const own = createOwnCertificate();
  const tls = { certificate: join(root, 'broker.crt'), key: join(root, 'broker.key') };
  await writeFile(tls.certificate, own.certificate);
  await writeFile(tls.key, own.key, { mode: 0o600 });
  const demo = options.declarations?.length ? null : await clock(root);
  const descriptors = demo === null ? (options.declarations ?? []) : [demo.declaration];
  const names = await namespaces(descriptors);
  const token = crypto.randomUUID().repeat(2);
  const port = options.port ?? 8799;
  const broker = await startBroker(
    BrokerConfigSchema.parse({
      host: options.host ?? '0.0.0.0',
      port,
      tls,
      auditPath: join(root, 'audit.jsonl'),
      nodes: [{ id: 'desk', tokenSha256s: [sha256(token)], zone: 'inner' }],
      serviceNamespaces: { desk: names },
    }),
  );
  const agent = await startAgent(
    NodeConfigSchema.parse({
      nodeId: 'desk',
      brokers: [
        {
          id: 'example',
          url: `https://127.0.0.1:${port}`,
          token,
          certificate: own.certificate,
        },
      ],
      agentSocket: join(root, 'agent.sock'),
      services: { bindings: [], grants: [], namespaces: names, descriptors },
    }),
  );
  const wire = createWireClient({ socketPath: agent.socketPath });
  while (!agent.connected) await Bun.sleep(20);
  return {
    socketPath: agent.socketPath,
    invite: () =>
      wire.devices.invite(options.url === undefined ? {} : { url: options.url }),
    async stop() {
      wire.close();
      await agent.stop();
      await broker.stop();
      demo?.stop();
      await rm(root, { recursive: true, force: true });
    },
  };
}

if (import.meta.main) {
  const example = await startDeviceExample({
    declarations: process.argv.slice(2).map((path) => resolve(path)),
  });
  const show = async () => {
    const invited = await example.invite();
    if (invited.status !== 'invited') throw new Error(JSON.stringify(invited));
    console.log(`\n${renderUnicodeCompact(invited.link)}\n\n${invited.link}\n`);
    console.log(
      `For one device, until ${invited.expiresAt}. Enter: another code. Ctrl-C: stop.`,
    );
    console.log(`STITCHWIRE_AGENT_SOCKET=${example.socketPath} stitchwire device list`);
  };
  for (const signal of ['SIGINT', 'SIGTERM'] as const)
    process.once(signal, () => void example.stop().then(() => process.exit(0)));
  await show();
  for await (const _ of console) await show();
}
