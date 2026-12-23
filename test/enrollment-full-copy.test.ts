import { describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import type {
  EnrollmentAdmissionRequest,
  EnrollmentNodeRequest,
} from '../packages/contracts/src/enrollment/request.ts';
import { FleetManifestSchema } from '../packages/contracts/src/fleet/manifest.ts';
import { createWireClient } from '../packages/local-client/src/client.ts';
import { startBroker } from '../packages/runtime/src/broker/runtime.ts';
import { BrokerConfigSchema } from '../packages/runtime/src/config/broker.ts';
import { sha256 } from '../packages/runtime/src/config/io.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { EnrollmentError } from '../packages/runtime/src/enrollment/failure.ts';
import { checkKept, materialFor } from '../packages/runtime/src/enrollment/material.ts';
import { prepareNode } from '../packages/runtime/src/enrollment/node.ts';
import { executeEnrollment } from '../packages/runtime/src/enrollment/operation.ts';
import {
  openBundle,
  reduceBundle,
  tablesFor,
} from '../packages/runtime/src/fleet/bundle.ts';
import {
  applyBrokerTables,
  applyNodeTables,
} from '../packages/runtime/src/fleet/projection.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { privateFile, service } from './drop-in-fixture.ts';
import { refusalOf } from './enrollment-results.ts';
import { SCENARIO_CEILING_MS } from './enrollment-scenarios/registry.ts';
import { enrollmentEntry } from './enrollment-stand.ts';
import { fieldsOf } from './narrow.ts';
import { fleetSigner } from './signed-fleet.ts';
import { freePort, PROCESS_START_CEILING_MS, until } from './support.ts';

const writePrivateJson = (path: string, value: unknown): void =>
  writeFileSync(path, `${JSON.stringify(value, null, 2)}\n`, { mode: 0o600 });

function enrollmentErrorCode(fn: () => unknown): string | null {
  try {
    fn();
    return null;
  } catch (error) {
    return error instanceof EnrollmentError ? error.code : null;
  }
}

describe('node enrollment with a kept copy:full bundle and no external material', () => {
  test(
    'plan, apply (adopt:true), status and detach succeed on a running copy:full node without mutating fleet.copy',
    async () => {
      const root = realpathSync(mkdtempSync('/tmp/wire-full-copy-'));
      const signing = fleetSigner('full-copy-key');
      const manifest = FleetManifestSchema.parse({
        version: 1,
        members: {
          hub: { copy: 'full', zone: 'inner' },
          worker: { copy: 'own', zone: 'inner' },
          peer: { copy: 'own', zone: 'inner' },
          edge: { copy: 'own', zone: 'outer' },
        },
        access: [{ from: 'hub', to: 'worker', peer: true }],
        serviceNamespaces: { hub: ['owner.'], worker: ['owner.'], edge: ['owner.'] },
        topicNamespaces: {
          'owner.hub.': { producer: 'hub', subscribers: ['hub'], maxTopics: 4 },
          'owner.worker.': { producer: 'worker', subscribers: ['hub'], maxTopics: 4 },
          'owner.edge.': { producer: 'edge', subscribers: ['hub'], maxTopics: 4 },
        },
      });
      const bundle = signing.edition(manifest, 10);
      const opened = openBundle(bundle, signing.trust, { requireFull: true });
      if (!opened.ok) throw new Error('fixture bundle invalid');
      const hubTables = tablesFor(opened.opened, 'hub');
      if (hubTables === null) throw new Error('missing hub tables');

      const port = freePort();
      const brokerUrl = `http://127.0.0.1:${port}`;
      const hubToken = 'h'.repeat(40);
      const brokerCopy = join(root, 'broker-fleet.json');
      const brokerConfigPath = join(root, 'broker.json');
      writePrivateJson(brokerCopy, bundle);
      const brokerRaw = applyBrokerTables(
        {
          host: '127.0.0.1',
          port,
          auditPath: join(root, 'broker-audit.jsonl'),
          nodes: [{ id: 'hub', tokenSha256s: [sha256(hubToken)] }],
          fleet: { trust: signing.trust, copy: brokerCopy, pollMs: 200 },
        },
        manifest,
      );
      writePrivateJson(brokerConfigPath, brokerRaw);

      const hubDir = join(root, 'hub');
      mkdirSync(hubDir, { mode: 0o700 });
      const svcPath = service(
        hubDir,
        join(hubDir, 'svc.json'),
        'owner.health',
        'svc.sock',
      );
      const topicPath = privateFile(join(hubDir, 'topic.json'), {
        topics: { 'owner.hub.tick': { delivery: 'ordered' } },
      });
      const hubCopy = join(hubDir, 'fleet-bundle.json');
      const hubConfigPath = join(hubDir, 'node.json');
      const hubSocket = join(hubDir, 'agent.sock');
      writePrivateJson(hubCopy, bundle);
      const hubRaw = applyNodeTables(
        {
          nodeId: 'hub',
          agentSocket: hubSocket,
          brokers: [{ id: 'primary', url: brokerUrl, token: hubToken }],
          fleet: { trust: signing.trust, copy: hubCopy, pollMs: 200 },
        },
        hubTables,
      );
      const initialHubConfig = {
        ...hubRaw,
        services: { ...fieldsOf(hubRaw.services), descriptors: [svcPath] },
        events: { ...fieldsOf(hubRaw.events), descriptors: [topicPath] },
      };
      writePrivateJson(hubConfigPath, initialHubConfig);
      const fleetCopyBefore = readFileSync(hubCopy);

      const broker = await startBroker(BrokerConfigSchema.parse(brokerRaw), {
        configPath: brokerConfigPath,
      });
      const agentStateDir = join(root, 'hub-state');
      mkdirSync(agentStateDir, { mode: 0o700 });
      const agentProcess = Bun.spawn(
        [process.execPath, enrollmentEntry, 'agent', '--config', hubConfigPath],
        {
          stdout: 'ignore',
          stderr: 'ignore',
          env: {
            ...process.env,
            STITCHWIRE_CONFIG_DIR: agentStateDir,
            STITCHWIRE_STATE_DIR: agentStateDir,
          },
        },
      );
      const client = createWireClient({ socketPath: hubSocket });
      try {
        expect(
          await until(async () => {
            try {
              const status = await client.status();
              return (
                status.connected &&
                status.bundle.serial === 10 &&
                status.bundle.config === 'aligned'
              );
            } catch {
              return false;
            }
          }, PROCESS_START_CEILING_MS),
        ).toBe(true);

        const baseRequest: EnrollmentNodeRequest = {
          v: 1,
          kind: 'node',
          requestId: crypto.randomUUID(),
          nodeId: 'hub',
          expectedVersion: RELEASE_VERSION,
          config: hubConfigPath,
          brokers: [{ id: 'primary', url: brokerUrl }],
          agentSocket: hubSocket,
          owner: {
            id: 'first',
            adopt: true,
            descriptors: [
              { kind: 'service', path: svcPath },
              { kind: 'topic', path: topicPath },
            ],
          },
          supervisor: { kind: 'existing' },
        };

        const planned = await executeEnrollment(baseRequest, 'plan');
        expect([planned.status, refusalOf(planned)]).toEqual(['planned', null]);

        const applied = await executeEnrollment(baseRequest, 'apply');
        expect([applied.status, refusalOf(applied)]).toEqual(['ready', null]);
        expect(readFileSync(hubCopy)).toEqual(fleetCopyBefore);

        const checked = await executeEnrollment(
          { ...baseRequest, requestId: crypto.randomUUID() },
          'status',
        );
        expect([checked.status, refusalOf(checked)]).toEqual(['ready', null]);

        const detached = await executeEnrollment(
          { ...baseRequest, requestId: crypto.randomUUID() },
          'detach',
        );
        expect([detached.status, refusalOf(detached)]).toEqual(['detached', null]);
        expect(readFileSync(hubCopy)).toEqual(fleetCopyBefore);

        // Negative control 1: broker admission plan for a copy:full member is still refused own-slice-only.
        const admissionReq: EnrollmentAdmissionRequest = {
          v: 1,
          kind: 'admission',
          requestId: crypto.randomUUID(),
          nodeId: 'hub',
          expectedVersion: RELEASE_VERSION,
          config: brokerConfigPath,
        };
        const brokerPlan = await executeEnrollment(admissionReq, 'plan');
        expect(refusalOf(brokerPlan)).toMatchObject({
          code: 'admission-denied',
          phase: 'preflight',
        });
        expect(
          enrollmentErrorCode(() => materialFor(opened.opened, signing.trust, 'hub')),
        ).toBe('admission-denied');

        // Negative control 2: external request.material carrying a full bundle is still refused.
        const badMaterialPath = join(root, 'full-material.json');
        writePrivateJson(badMaterialPath, { trust: signing.trust, bundle });
        const externalFull = await executeEnrollment(
          { ...baseRequest, requestId: crypto.randomUUID(), material: badMaterialPath },
          'plan',
        );
        expect(refusalOf(externalFull)).toMatchObject({
          code: 'bundle-invalid',
          phase: 'preflight',
        });

        // Negative control 3: a copy:own inner node refuses a kept full bundle at fleet.copy.
        const ownDir = join(root, 'own-with-full');
        mkdirSync(ownDir, { mode: 0o700 });
        const ownCopy = join(ownDir, 'fleet-bundle.json');
        const ownConfigPath = join(ownDir, 'node.json');
        writePrivateJson(ownCopy, bundle);
        writePrivateJson(ownConfigPath, {
          nodeId: 'worker',
          agentSocket: join(ownDir, 'agent.sock'),
          brokers: [{ id: 'primary', url: brokerUrl, token: 'w'.repeat(40) }],
          fleet: { trust: signing.trust, copy: ownCopy, pollMs: 200 },
        });
        const ownWithFull = await executeEnrollment(
          {
            ...baseRequest,
            requestId: crypto.randomUUID(),
            nodeId: 'worker',
            config: ownConfigPath,
            agentSocket: join(ownDir, 'agent.sock'),
            owner: { id: 'first', descriptors: [] },
          },
          'plan',
        );
        expect(refusalOf(ownWithFull)).toMatchObject({
          code: 'bundle-invalid',
          phase: 'preflight',
        });

        // Negative control 4: an outer node refuses a kept full bundle at fleet.copy.
        const outerConfigPath = join(ownDir, 'outer.json');
        writePrivateJson(outerConfigPath, {
          nodeId: 'edge',
          agentSocket: join(ownDir, 'outer.sock'),
          brokers: [{ id: 'primary', url: brokerUrl, token: 'e'.repeat(40) }],
          fleet: { trust: signing.trust, copy: ownCopy, pollMs: 200 },
        });
        const outerWithFull = await executeEnrollment(
          {
            ...baseRequest,
            requestId: crypto.randomUUID(),
            nodeId: 'edge',
            config: outerConfigPath,
            agentSocket: join(ownDir, 'outer.sock'),
            owner: { id: 'first', descriptors: [] },
          },
          'plan',
        );
        expect(refusalOf(outerWithFull)).toMatchObject({
          code: 'bundle-invalid',
          phase: 'preflight',
        });

        // Negative control 5: a copy:own node refuses a multi-slice kept bundle through executeEnrollment.
        const multiSliceCopy = join(ownDir, 'multi-slice.json');
        const multiSliceConfigPath = join(ownDir, 'multi-slice-node.json');
        const workerSlice = reduceBundle(opened.opened, 'worker');
        const peerSlice = reduceBundle(opened.opened, 'peer');
        if (workerSlice === null || peerSlice === null)
          throw new Error('expected own slices');
        writePrivateJson(multiSliceCopy, {
          ...workerSlice,
          slices: { ...workerSlice.slices, ...peerSlice.slices },
        });
        writePrivateJson(multiSliceConfigPath, {
          nodeId: 'worker',
          agentSocket: join(ownDir, 'multi.sock'),
          brokers: [{ id: 'primary', url: brokerUrl, token: 'w'.repeat(40) }],
          fleet: { trust: signing.trust, copy: multiSliceCopy, pollMs: 200 },
        });
        const multiSlicePlan = await executeEnrollment(
          {
            ...baseRequest,
            requestId: crypto.randomUUID(),
            nodeId: 'worker',
            config: multiSliceConfigPath,
            agentSocket: join(ownDir, 'multi.sock'),
            owner: { id: 'first', descriptors: [] },
          },
          'plan',
        );
        expect(refusalOf(multiSlicePlan)).toMatchObject({
          code: 'bundle-invalid',
          phase: 'preflight',
        });

        // Negative control 6: a node outside manifest.members is refused bundle-invalid through executeEnrollment.
        const strangerConfigPath = join(ownDir, 'stranger.json');
        writePrivateJson(strangerConfigPath, {
          nodeId: 'stranger',
          agentSocket: join(ownDir, 'stranger.sock'),
          brokers: [{ id: 'primary', url: brokerUrl, token: 's'.repeat(40) }],
          fleet: { trust: signing.trust, copy: hubCopy, pollMs: 200 },
        });
        const strangerPlan = await executeEnrollment(
          {
            ...baseRequest,
            requestId: crypto.randomUUID(),
            nodeId: 'stranger',
            config: strangerConfigPath,
            agentSocket: join(ownDir, 'stranger.sock'),
            owner: { id: 'first', descriptors: [] },
          },
          'plan',
        );
        expect(refusalOf(strangerPlan)).toMatchObject({
          code: 'bundle-invalid',
          phase: 'preflight',
        });

        // Negative control 7: two distinct signed full bundles at the same serial conflict.
        const otherManifest = FleetManifestSchema.parse({
          ...manifest,
          serviceNamespaces: {
            hub: ['owner.', 'extra.'],
            worker: ['owner.'],
            edge: ['owner.'],
          },
        });
        const otherOpened = openBundle(
          signing.edition(otherManifest, 10),
          signing.trust,
          {
            requireFull: true,
          },
        );
        if (!otherOpened.ok) throw new Error('expected other bundle');
        expect(
          enrollmentErrorCode(() =>
            checkKept(hubCopy, signing.trust, otherOpened.opened, 'hub'),
          ),
        ).toBe('bundle-conflict');

        // Negative control 8: prepareNode refuses material:null before creating config, socket dir, or fleet.copy.
        const freshDir = join(root, 'fresh-no-material');
        const freshConfigPath = join(freshDir, 'node.json');
        const freshSocketDir = join(freshDir, 'state');
        const freshRequest: EnrollmentNodeRequest = {
          ...baseRequest,
          requestId: crypto.randomUUID(),
          config: freshConfigPath,
          agentSocket: join(freshSocketDir, 'agent.sock'),
        };
        expect(
          enrollmentErrorCode(() =>
            prepareNode(
              freshRequest,
              { config: null, material: null, opened: opened.opened, tables: hubTables },
              null,
            ),
          ),
        ).toBe('material-required');
        expect(existsSync(freshConfigPath)).toBe(false);
        expect(existsSync(freshSocketDir)).toBe(false);

        const missingCopyPath = join(root, 'missing-fleet-copy.json');
        const existingWithoutCopy = NodeConfigSchema.parse({
          nodeId: 'hub',
          agentSocket: hubSocket,
          brokers: [{ id: 'primary', url: brokerUrl, token: hubToken }],
          fleet: { trust: signing.trust, copy: missingCopyPath, pollMs: 200 },
        });
        expect(
          enrollmentErrorCode(() =>
            prepareNode(
              baseRequest,
              {
                config: existingWithoutCopy,
                material: null,
                opened: opened.opened,
                tables: hubTables,
              },
              null,
            ),
          ),
        ).toBe('material-required');
        expect(existsSync(missingCopyPath)).toBe(false);
      } finally {
        client.close();
        agentProcess.kill('SIGTERM');
        await agentProcess.exited;
        await broker.stop();
        rmSync(root, { recursive: true, force: true });
      }
    },
    SCENARIO_CEILING_MS,
  );
});
