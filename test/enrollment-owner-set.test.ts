import { expect, test } from 'bun:test';
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import {
  type LocalStatus,
  LocalStatusSchema,
} from '../packages/contracts/src/door/status.ts';
import {
  type EnrollmentDescriptor,
  type EnrollmentNodeRequest,
  EnrollmentNodeRequestSchema,
} from '../packages/contracts/src/enrollment/request.ts';
import type { EventDeclareAck } from '../packages/contracts/src/protocol/topic.ts';
import type { ServiceDeclareAck } from '../packages/contracts/src/service/declaration.ts';
import { createWireClient } from '../packages/local-client/src/client.ts';
import { NodeConfigSchema } from '../packages/runtime/src/config/node.ts';
import { EnrollmentError } from '../packages/runtime/src/enrollment/failure.ts';
import {
  checkNode,
  nodeObservation,
} from '../packages/runtime/src/enrollment/observe.ts';
import { ServiceDeclarer } from '../packages/runtime/src/node/service-declarations.ts';
import { TopicDeclarer } from '../packages/runtime/src/node/topic-declarations.ts';
import { RELEASE_VERSION } from '../packages/runtime/src/release-version.ts';
import { status as baseStatus } from './doctor-fixture.ts';
import { enrollmentEvents } from './enrollment-events.ts';
import { refusalOf } from './enrollment-results.ts';
import { SCENARIO_CEILING_MS } from './enrollment-scenarios/registry.ts';
import { enrollmentLimits, enrollmentStand } from './enrollment-stand.ts';

async function startEnrolledStand() {
  const stand = await enrollmentStand();
  const admitted = (await stand.cli(stand.admission, 'apply')).result;
  expect(admitted.status).toBe('admitted');
  await stand.startWorker();
  await stand.awaitProofRoute();
  return stand;
}

function ownerRequest(
  stand: Awaited<ReturnType<typeof enrollmentStand>>,
  ownerId: string,
  descriptors: EnrollmentDescriptor[],
) {
  return {
    ...stand.request,
    requestId: crypto.randomUUID(),
    owner: { id: ownerId, descriptors },
  };
}

function invoke(reader: ReturnType<typeof createWireClient>, service: string) {
  return reader.invokeService({
    to: 'worker',
    service,
    revision: '1',
    operation: 'read',
    payload: '{}',
    timeoutMs: 1000,
  });
}

test(
  'shrinking an owner binding set to empty fails status before apply and withdraws both bindings on apply',
  async () => {
    const stand = await startEnrolledStand();
    const reader = createWireClient({ socketPath: stand.observer.socket });
    try {
      const initial = (await stand.cli(stand.request, 'apply')).result;
      expect([initial.status, refusalOf(initial)?.code ?? null]).toEqual(['ready', null]);
      expect(stand.config().services.descriptors).toEqual([stand.first.declarationPath]);
      expect(stand.config().events.descriptors).toEqual([stand.first.topicPath]);

      const empty = ownerRequest(stand, 'first', []);
      const beforeStatus = (await stand.cli(empty, 'status')).result;
      expect(beforeStatus.status).toBe('failed');
      expect(refusalOf(beforeStatus)).toMatchObject({
        code: 'declaration-refused',
        phase: 'verification',
      });
      // Read-only status leaves the current configuration untouched.
      expect(stand.config().services.descriptors).toEqual([stand.first.declarationPath]);
      expect(stand.config().events.descriptors).toEqual([stand.first.topicPath]);

      const applied = (await stand.cli(empty, 'apply')).result;
      expect([applied.status, refusalOf(applied)?.code ?? null]).toEqual(['ready', null]);
      expect(stand.config().services.descriptors).toEqual([]);
      expect(stand.config().events.descriptors).toEqual([]);

      const status = await nodeObservation(empty);
      if (status === null) throw new Error('expected running worker status');
      expect(status.services.declarations.descriptors).toEqual([]);
      expect(status.events.declarations.descriptors).toEqual([]);
      expect(status.services.declarations.lanes[0]).toMatchObject({
        accepted: 0,
        refused: [],
      });
      expect(status.events.declarations.lanes[0]).toMatchObject({
        accepted: 0,
        refused: [],
      });
      expect((await invoke(reader, 'owner.first')).outcome.status).toBe('failure');

      const afterStatus = (await stand.cli(ownerRequest(stand, 'first', []), 'status'))
        .result;
      expect([afterStatus.status, refusalOf(afterStatus)?.code ?? null]).toEqual([
        'ready',
        null,
      ]);

      // Negative control: asking status for the withdrawn bindings now fails verification.
      const staleDesired = (
        await stand.cli(ownerRequest(stand, 'first', stand.first.bindings), 'status')
      ).result;
      expect(refusalOf(staleDesired)).toMatchObject({
        code: 'declaration-refused',
        phase: 'verification',
      });
    } finally {
      reader.close();
      await stand.stop();
    }
  },
  SCENARIO_CEILING_MS,
);

test(
  'partial owner shrink refuses status before apply and removes only the dropped binding on apply',
  async () => {
    const stand = await startEnrolledStand();
    const reader = createWireClient({ socketPath: stand.observer.socket });
    try {
      const initial = (await stand.cli(stand.request, 'apply')).result;
      expect([initial.status, refusalOf(initial)?.code ?? null]).toEqual(['ready', null]);

      const serviceOnly: EnrollmentDescriptor[] = [
        { kind: 'service', path: stand.first.declarationPath },
      ];
      const beforeStatus = (
        await stand.cli(ownerRequest(stand, 'first', serviceOnly), 'status')
      ).result;
      expect(beforeStatus.status).toBe('failed');
      expect(refusalOf(beforeStatus)).toMatchObject({
        code: 'declaration-refused',
        phase: 'verification',
      });

      const applied = (
        await stand.cli(ownerRequest(stand, 'first', serviceOnly), 'apply')
      ).result;
      expect([applied.status, refusalOf(applied)?.code ?? null]).toEqual(['ready', null]);
      expect(stand.config().services.descriptors).toEqual([stand.first.declarationPath]);
      expect(stand.config().events.descriptors).toEqual([]);

      const status = await nodeObservation(stand.request);
      if (status === null) throw new Error('expected running worker status');
      expect(status.services.declarations.descriptors).toMatchObject([
        { path: stand.first.declarationPath, state: 'loaded' },
      ]);
      expect(status.events.declarations.descriptors).toEqual([]);
      expect(status.events.declarations.lanes[0]).toMatchObject({
        accepted: 0,
        refused: [],
      });
      expect((await invoke(reader, 'owner.first')).outcome.status).toBe('response');

      const afterStatus = (
        await stand.cli(ownerRequest(stand, 'first', serviceOnly), 'status')
      ).result;
      expect([afterStatus.status, refusalOf(afterStatus)?.code ?? null]).toEqual([
        'ready',
        null,
      ]);
    } finally {
      reader.close();
      await stand.stop();
    }
  },
  SCENARIO_CEILING_MS,
);

test(
  'shrinking one owner to empty preserves a neighboring owner and keeps its bindings loaded and callable',
  async () => {
    const stand = await startEnrolledStand();
    const reader = createWireClient({ socketPath: stand.observer.socket });
    const publisher = createWireClient({ socketPath: stand.worker.socket });
    let feed: { close(): void } | undefined;
    try {
      expect((await stand.cli(stand.request, 'apply')).result.status).toBe('ready');
      expect(
        (await stand.cli(ownerRequest(stand, 'second', stand.second.bindings), 'apply'))
          .result.status,
      ).toBe('ready');
      const secondFeed = await enrollmentEvents(reader, publisher, stand.second.topic);
      feed = secondFeed.feed;
      await secondFeed.deliver();

      const beforeShrink = (await stand.cli(ownerRequest(stand, 'first', []), 'status'))
        .result;
      expect(refusalOf(beforeShrink)).toMatchObject({
        code: 'declaration-refused',
        phase: 'verification',
      });

      const shrunk = (await stand.cli(ownerRequest(stand, 'first', []), 'apply')).result;
      expect([shrunk.status, refusalOf(shrunk)?.code ?? null]).toEqual(['ready', null]);
      expect(stand.config().services.descriptors).toEqual([stand.second.declarationPath]);
      expect(stand.config().events.descriptors).toEqual([stand.second.topicPath]);

      const status = await nodeObservation(stand.request);
      if (status === null) throw new Error('expected running worker status');
      expect(status.services.declarations.descriptors).toMatchObject([
        { path: stand.second.declarationPath, state: 'loaded' },
      ]);
      expect(status.events.declarations.descriptors).toMatchObject([
        { path: stand.second.topicPath, state: 'loaded' },
      ]);
      expect((await invoke(reader, 'owner.second')).outcome.status).toBe('response');
      expect((await invoke(reader, 'owner.first')).outcome.status).toBe('failure');
      await secondFeed.deliver();

      expect(
        (await stand.cli(ownerRequest(stand, 'first', []), 'status')).result.status,
      ).toBe('ready');
      expect(
        (await stand.cli(ownerRequest(stand, 'second', stand.second.bindings), 'status'))
          .result.status,
      ).toBe('ready');
    } finally {
      feed?.close();
      publisher.close();
      reader.close();
      await stand.stop();
    }
  },
  SCENARIO_CEILING_MS,
);

test(
  'reattaching an owner after detach and cross-owner takeover does not treat the released binding as removed',
  async () => {
    const stand = await startEnrolledStand();
    const reader = createWireClient({ socketPath: stand.observer.socket });
    try {
      expect((await stand.cli(stand.request, 'apply')).result.status).toBe('ready');
      const detached = (
        await stand.cli(ownerRequest(stand, 'first', stand.first.bindings), 'detach')
      ).result;
      expect([detached.status, refusalOf(detached)?.code ?? null]).toEqual([
        'detached',
        null,
      ]);

      const ownersBeforeTakeover = JSON.parse(
        readFileSync(join(`${stand.worker.config}.enrollment`, 'owners.json'), 'utf8'),
      );
      expect(ownersBeforeTakeover.first).toMatchObject({
        attached: false,
        managed: [],
        descriptors: stand.first.bindings,
      });

      // Second owner claims the paths first detached.
      const takeover = (
        await stand.cli(ownerRequest(stand, 'second', stand.first.bindings), 'apply')
      ).result;
      expect([takeover.status, refusalOf(takeover)?.code ?? null]).toEqual([
        'ready',
        null,
      ]);

      // First owner applies a different binding set and must not falsely fail on second's bindings.
      const reattached = (
        await stand.cli(ownerRequest(stand, 'first', stand.second.bindings), 'apply')
      ).result;
      expect([reattached.status, refusalOf(reattached)?.code ?? null]).toEqual([
        'ready',
        null,
      ]);

      expect(stand.config().services.descriptors).toEqual([
        stand.first.declarationPath,
        stand.second.declarationPath,
      ]);
      expect(stand.config().events.descriptors).toEqual([
        stand.first.topicPath,
        stand.second.topicPath,
      ]);
      expect((await invoke(reader, 'owner.first')).outcome.status).toBe('response');
      expect((await invoke(reader, 'owner.second')).outcome.status).toBe('response');
      expect(
        (await stand.cli(ownerRequest(stand, 'first', stand.second.bindings), 'status'))
          .result.status,
      ).toBe('ready');
      expect(
        (await stand.cli(ownerRequest(stand, 'second', stand.first.bindings), 'status'))
          .result.status,
      ).toBe('ready');
    } finally {
      reader.close();
      await stand.stop();
    }
  },
  SCENARIO_CEILING_MS,
);

function writeServiceDeclaration(path: string, root: string, service: string): void {
  const binding = {
    service,
    descriptorPath: join(root, `${service}.descriptor.json`),
    socketPath: join(root, `${service}.sock`),
    endpointPath: '/wire',
    maxInflight: 4,
    limits: enrollmentLimits,
  };
  writeFileSync(
    path,
    JSON.stringify({
      binding,
      callers: [{ caller: 'observer', scope: { kind: 'service-read' } }],
    }),
    { mode: 0o600 },
  );
}

function writeTopicDescriptor(path: string, topic: string): void {
  writeFileSync(path, JSON.stringify({ topics: { [topic]: { delivery: 'ordered' } } }), {
    mode: 0o600,
  });
}

function nodeConfigOf(bindings: readonly EnrollmentDescriptor[]) {
  return NodeConfigSchema.parse({
    nodeId: 'worker',
    brokers: [{ id: 'primary', url: 'http://127.0.0.1:9', token: 'x'.repeat(40) }],
    services: {
      bindings: [],
      grants: [],
      namespaces: ['owner.'],
      descriptors: bindings
        .filter((entry) => entry.kind === 'service')
        .map((entry) => entry.path),
    },
    events: {
      namespaces: { publish: ['owner.events.'], subscribe: [] },
      descriptors: bindings
        .filter((entry) => entry.kind === 'topic')
        .map((entry) => entry.path),
    },
  });
}

function writeNodeConfigFile(
  configPath: string,
  bindings: readonly EnrollmentDescriptor[],
): void {
  writeFileSync(configPath, JSON.stringify(nodeConfigOf(bindings)), { mode: 0o600 });
}

async function serviceDeclarationSnapshot(dir: string, paths: readonly string[]) {
  const { services } = nodeConfigOf(paths.map((path) => ({ kind: 'service', path })));
  const declarer = new ServiceDeclarer(
    'worker',
    services,
    () => {},
    60_000,
    join(dir, 'services.d'),
  );
  declarer.attach('primary', {
    connected: true,
    declareServices: async (sent): Promise<ServiceDeclareAck> => ({
      accepted: sent.grants.length,
      refused: [],
    }),
  });
  await declarer.refresh();
  declarer.stop();
  return declarer.snapshot();
}

async function topicDeclarationSnapshot(dir: string, paths: readonly string[]) {
  const { events } = nodeConfigOf(paths.map((path) => ({ kind: 'topic', path })));
  const declarer = new TopicDeclarer('worker', events, 60_000, join(dir, 'events.d'));
  declarer.attach('primary', {
    connected: true,
    declareTopics: async (sent): Promise<EventDeclareAck> => ({
      accepted: Object.keys(sent.topics),
      refused: [],
    }),
  });
  await declarer.refresh();
  declarer.stop();
  return declarer.snapshot();
}

function buildLocalStatus(
  configPath: string,
  services: Awaited<ReturnType<typeof serviceDeclarationSnapshot>>,
  topics: Awaited<ReturnType<typeof topicDeclarationSnapshot>>,
): LocalStatus {
  const base = baseStatus();
  const now = new Date().toISOString();
  return LocalStatusSchema.parse({
    ...base,
    nodeId: 'worker',
    serves: true,
    lanes: base.lanes.map((lane) => ({
      ...lane,
      url: 'http://127.0.0.1:9',
      serves: true,
    })),
    events: {
      ...base.events,
      namespaces: { publish: ['owner.events.'], subscribe: [] },
      declarations: topics,
    },
    services: { namespaces: ['owner.'], declarations: services },
    bundle: {
      ...base.bundle,
      serial: 1,
      issuedAt: now,
      signer: 'test-key',
      config: 'aligned',
      checkedAt: now,
      copy: 'own',
      lanes: [{ lane: 'primary', serial: 1, syncedAt: now, detail: null }],
    },
    config: { path: configPath, mode: '600' },
  });
}

function checkNodeVerdict(
  status: LocalStatus,
  request: EnrollmentNodeRequest,
  desired: readonly EnrollmentDescriptor[],
  removed: readonly EnrollmentDescriptor[],
): string {
  try {
    checkNode(status, request, 1, desired, removed);
    return 'ok';
  } catch (error) {
    if (error instanceof EnrollmentError) return error.code;
    throw error;
  }
}

test('checkNode rejects stale agent readings, missing config entries, and incomplete same-path kind changes', async () => {
  const root = realpathSync(mkdtempSync('/tmp/wos-'));
  try {
    mkdirSync(join(root, 'services.d'), { recursive: true, mode: 0o700 });
    mkdirSync(join(root, 'events.d'), { recursive: true, mode: 0o700 });
    const configPath = join(root, 'worker.json');
    const servicePath = join(root, 'service1.json');
    const topicPath = join(root, 'topic1.json');
    writeServiceDeclaration(servicePath, root, 'owner.one');
    writeTopicDescriptor(topicPath, 'owner.events.one');
    const serviceEntry: EnrollmentDescriptor = { kind: 'service', path: servicePath };
    const topicEntry: EnrollmentDescriptor = { kind: 'topic', path: topicPath };
    const request = EnrollmentNodeRequestSchema.parse({
      v: 1,
      kind: 'node',
      requestId: crypto.randomUUID(),
      nodeId: 'worker',
      expectedVersion: RELEASE_VERSION,
      config: configPath,
      brokers: [{ id: 'primary', url: 'http://127.0.0.1:9' }],
      agentSocket: join(root, 'worker.sock'),
      supervisor: { kind: 'existing' },
      owner: { id: 'first', descriptors: [] },
    });

    const loadedServices = await serviceDeclarationSnapshot(root, [servicePath]);
    const emptyServices = await serviceDeclarationSnapshot(root, []);
    const loadedTopics = await topicDeclarationSnapshot(root, [topicPath]);
    const emptyTopics = await topicDeclarationSnapshot(root, []);
    const verdict = (
      services: typeof loadedServices,
      topics: typeof loadedTopics,
      desired: readonly EnrollmentDescriptor[],
      removed: readonly EnrollmentDescriptor[],
    ) =>
      checkNodeVerdict(
        buildLocalStatus(configPath, services, topics),
        request,
        desired,
        removed,
      );

    // (a) After node.json shrinks to [], checkNode refuses while the agent still holds removed readings.
    writeNodeConfigFile(configPath, []);
    expect(verdict(loadedServices, loadedTopics, [], [serviceEntry, topicEntry])).toBe(
      'declaration-refused',
    );
    expect(verdict(loadedServices, emptyTopics, [], [serviceEntry, topicEntry])).toBe(
      'declaration-refused',
    );
    expect(verdict(emptyServices, loadedTopics, [], [serviceEntry, topicEntry])).toBe(
      'declaration-refused',
    );
    // Positive control: once both readings are gone and acked at 0, verification passes.
    expect(verdict(emptyServices, emptyTopics, [], [serviceEntry, topicEntry])).toBe(
      'ok',
    );

    // (b) When desired is missing from node.json, status refuses even if the agent still has it loaded.
    writeNodeConfigFile(configPath, [topicEntry]);
    expect(verdict(loadedServices, loadedTopics, [serviceEntry], [])).toBe(
      'declaration-refused',
    );
    writeNodeConfigFile(configPath, [serviceEntry]);
    expect(verdict(loadedServices, loadedTopics, [topicEntry], [])).toBe(
      'declaration-refused',
    );
    // Positive control: both present in node.json and loaded in the agent passes.
    writeNodeConfigFile(configPath, [serviceEntry, topicEntry]);
    expect(verdict(loadedServices, loadedTopics, [serviceEntry, topicEntry], [])).toBe(
      'ok',
    );

    // (c) Same-path kind change (service -> topic): requires old service absent and new topic loaded.
    const sharedPath = join(root, 'shared-binding.json');
    const oldService: EnrollmentDescriptor = { kind: 'service', path: sharedPath };
    const newTopic: EnrollmentDescriptor = { kind: 'topic', path: sharedPath };
    writeServiceDeclaration(sharedPath, root, 'owner.shared');
    const staleSharedService = await serviceDeclarationSnapshot(root, [sharedPath]);
    writeTopicDescriptor(sharedPath, 'owner.events.shared');
    const loadedSharedTopic = await topicDeclarationSnapshot(root, [sharedPath]);

    // Still reported as a service in the agent after node.json switched to topic -> refused.
    writeNodeConfigFile(configPath, [newTopic]);
    expect(verdict(staleSharedService, loadedSharedTopic, [newTopic], [oldService])).toBe(
      'declaration-refused',
    );
    // Still listed under services.descriptors in node.json even if agent dropped it -> refused.
    writeNodeConfigFile(configPath, [oldService, newTopic]);
    expect(verdict(emptyServices, loadedSharedTopic, [newTopic], [oldService])).toBe(
      'declaration-refused',
    );
    // Old service dropped from config and agent, but new topic not yet loaded in agent -> refused.
    writeNodeConfigFile(configPath, [newTopic]);
    expect(verdict(emptyServices, emptyTopics, [newTopic], [oldService])).toBe(
      'declaration-refused',
    );
    // Positive control: old service gone from config and agent, new topic configured and loaded -> ok.
    expect(verdict(emptyServices, loadedSharedTopic, [newTopic], [oldService])).toBe(
      'ok',
    );
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
