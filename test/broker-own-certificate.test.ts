import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { X509Certificate } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { readBrokerLiveness } from '../packages/local-client/src/broker-health.ts';
import { createOwnCertificate } from '../packages/runtime/src/broker/own-certificate.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import type { BrokerConfig } from '../packages/runtime/src/config/broker.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { createAgent } from '../packages/runtime/src/node/multi-home-agent.ts';
import { brokerReading } from '../packages/runtime/src/service/half.ts';
import { brokerFetch } from '../packages/runtime/src/transport/pinned.ts';
import { brokerConfig, freePort, until } from './support.ts';

const root = mkdtempSync(join(tmpdir(), 'wire-own-cert-'));
const token = 'a'.repeat(64);
const own = createOwnCertificate();
const other = createOwnCertificate();
const files = { certificate: join(root, 'broker.crt'), key: join(root, 'broker.key') };
let url = '';
let config: BrokerConfig;
let broker: Awaited<ReturnType<typeof startBroker>>;

beforeAll(async () => {
  writeFileSync(files.certificate, own.certificate);
  writeFileSync(files.key, own.key, { mode: 0o600 });
  const port = freePort();
  url = `https://127.0.0.1:${port}`;
  config = brokerConfig({ worker: token }, { host: '0.0.0.0', port, tls: files });
  broker = await startBroker(config);
});
afterAll(async () => {
  await broker.stop();
  rmSync(root, { recursive: true, force: true });
});

const node = (certificate: string | undefined, at = url) => ({
  nodeId: 'worker',
  brokers: [{ id: 'home', url: at, token, ...(certificate && { certificate }) }],
  agentSocket: join(root, 'agent.sock'),
});

describe('a certificate the broker makes for itself', () => {
  test('is one self-signed certificate that signs no other and has no end', () => {
    const read = new X509Certificate(own.certificate);
    expect(read.verify(read.publicKey)).toBe(true);
    expect(read.ca).toBe(false);
    expect(read.validTo).toContain('9999');
    expect(own.certificate).not.toBe(other.certificate);
    expect(own.certificate).not.toContain('PRIVATE');
  });

  test('is read by whoever names it and by nobody else', async () => {
    const read = (certificate: string | undefined) =>
      readBrokerLiveness(url, { fetch: brokerFetch(certificate) });
    expect((await read(own.certificate)).ok).toBe(true);
    await expect(read(other.certificate)).rejects.toMatchObject({ code: 'transport' });
    await expect(read(undefined)).rejects.toMatchObject({ code: 'transport' });
  });

  test('is known to the machine of the broker from its own configuration', async () => {
    const reading = await brokerReading(() => config)(AbortSignal.timeout(5_000));
    expect(reading.version).not.toBeNull();
  });
});

describe('a node of a broker without a public name', () => {
  /** What the one lane of a node came to: connected, or the first reason it was not. */
  async function lane(certificate: string | undefined): Promise<string | undefined> {
    const agent = createAgent(NodeConfigSchema.parse(node(certificate)));
    const outcome = async () => {
      const [only] = (await agent.status()).lanes;
      return only?.connected ? 'connected' : only?.lastFailure?.reason;
    };
    try {
      expect(await until(async () => (await outcome()) !== undefined)).toBe(true);
      return outcome();
    } finally {
      agent.stop();
    }
  }

  test('connects with the certificate it names', async () => {
    expect(await lane(own.certificate)).toBe('connected');
  });

  test('does not connect to a broker with another certificate, or without naming one', async () => {
    expect(await lane(other.certificate)).not.toBe('connected');
    expect(await lane(undefined)).not.toBe('connected');
  });

  test('may name one certificate, and only for an encrypted address', () => {
    const accepts = (certificate: string, at?: string) =>
      NodeConfigSchema.safeParse(node(certificate, at)).success;
    expect(accepts(own.certificate)).toBe(true);
    expect(accepts(own.certificate, 'http://127.0.0.1:8790')).toBe(false);
    expect(accepts(own.certificate + other.certificate)).toBe(false);
    expect(accepts(own.key)).toBe(false);
  });
});
