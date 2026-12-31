import { join, resolve } from 'node:path';
import rootManifest from '../../package.json' with { type: 'json' };
import { root, run } from './run.ts';

/**
 * A consumer that imports the main entry typechecks under NodeNext and Bundler resolution, and one that
 * imports only `@stitchwire/client/contracts` typechecks with no `@types/node`.
 */
export async function proveConsumerTypes(scratch: string): Promise<void> {
  await Bun.write(
    join(scratch, 'consumer.ts'),
    `import {
    brokerHealthUrl,
    classifyWireFailure,
    createWireClient,
    defaultEventDropInDir,
    defaultNodeConfigPath,
    defaultServiceDropInDir,
    defaultWireSocketPath,
    extractWireClientError,
    extractWireServiceError,
    followServiceStream,
    isPlannedStreamEnd,
    isTopicAuthorized,
    isTopicInNamespace,
    parseServiceDeclaration,
    parseTopicDescriptor,
    readBrokerHealth,
    readBrokerLiveness,
    removeServiceDeclarationFile,
    removeTopicDescriptorFile,
    SERVICE_MAX_DECLARATION_BYTES,
    ServiceDescriptorSchema,
    streamEndReasonOf,
    TOPIC_MAX_DESCRIPTOR_BYTES,
    wireErrorCode,
    writeServiceDeclarationFile,
    writeTopicDescriptorFile,
    type BrokerHealth,
    type BrokerHealthResult,
    type BrokerLiveness,
    type CallResult,
    type FollowPermanentFailurePolicy,
    type FollowServiceItem,
    type FollowServiceOptions,
    type ServiceDescriptor,
    type StreamItem,
    type TopicDescriptor,
    type WireFailureClassification,
    type WireFeed,
  } from '@stitchwire/client';
  import { connectMachines, type ConnectMachine, type ConnectOutcome } from '@stitchwire/client/connect';
  import {
    createFileStreamResponse,
    createFileUploadReceiver,
    createServiceIngress,
    FileUploadRejection,
    serviceCaller,
    type CommittedFileUpload,
    type FileStreamSource,
    type ServiceCaller,
  } from '@stitchwire/client/server';
  const client = createWireClient({ socketPath: defaultWireSocketPath() });
  const call: Promise<CallResult> = client.call({ to: 'worker', argv: ['read'] });
  const stream: WireFeed<StreamItem> = client.stream({ to: 'worker', profile: 'logs' });
  const here: ConnectMachine = { name: 'laptop', run: async () => ({ exitCode: 0 }) };
  const connecting: Promise<ConnectOutcome> = connectMachines({ here, others: [] });
  void connecting;
  // @ts-expect-error argv must be an array
  client.call({ to: 'worker', argv: 'shell string' });
  // @ts-expect-error no caller-selected executable path
  client.stream({ to: 'worker', profile: 'logs', bin: '/bin/sh' });
  void call; void stream;
  const declaration = parseServiceDeclaration({});
  if (declaration.ok) { const callers: number = declaration.value.callers.length; void callers; } else { const detail: string = declaration.detail; void detail; }
  const topics = parseTopicDescriptor({});
  if (topics.ok) { const td: TopicDescriptor = topics.value; void td; }
  const maxBytes: number = SERVICE_MAX_DECLARATION_BYTES + TOPIC_MAX_DESCRIPTOR_BYTES;
  const descriptor: ServiceDescriptor = ServiceDescriptorSchema.parse({});
  const healthUrl: string = brokerHealthUrl('wss://broker.example.test');
  const healthPromise: Promise<BrokerHealth> = readBrokerHealth(healthUrl);
  const liveness: Promise<BrokerLiveness> = readBrokerLiveness(healthUrl);
  const laneHealth: Promise<BrokerHealthResult> = client.brokerHealth({ lane: 'primary' });
  void liveness; void laneHealth;
  const authorized: boolean = isTopicInNamespace('owner.', 'owner.x') && isTopicAuthorized('owner.x', { subscribe: [] }, 'subscribe');
  const failure = wireErrorCode(new Error('x'));
  const code: string | undefined = failure?.source === 'service' ? failure.code : failure?.code;
  const verdict: WireFailureClassification | undefined = classifyWireFailure(new Error('x'));
  const planned: boolean = isPlannedStreamEnd(new Error('x'));
  const endReason = streamEndReasonOf(new Error('x'));
  const permPolicy: FollowPermanentFailurePolicy = 'stop';
  const followedService: WireFeed<FollowServiceItem<number>> = followServiceStream<number>(
    async () => (async function* () { yield 1; })(),
    { silenceTimeoutMs: 5_000, onPermanentFailure: permPolicy, onComplete: 'reconnect' } satisfies FollowServiceOptions,
  );
  const followedTopic = client.follow({ topic: 'example.events' }, { silenceTimeoutMs: 5_000, onPermanentFailure: permPolicy });
  void maxBytes; void descriptor; void healthPromise; void authorized; void code; void verdict;
  void planned; void endReason; void followedService; void followedTopic;
  void extractWireServiceError; void extractWireClientError;
  void defaultNodeConfigPath; void defaultServiceDropInDir; void defaultEventDropInDir;
  void writeServiceDeclarationFile; void removeServiceDeclarationFile;
  void writeTopicDescriptorFile; void removeTopicDescriptorFile;
  void createServiceIngress; void serviceCaller; void createFileStreamResponse;
  void createFileUploadReceiver; void FileUploadRejection;
  const _serverTypes: [ServiceCaller?, CommittedFileUpload?, FileStreamSource?] = [];
  void _serverTypes;
  `,
  );
  // Browser-only typecheck for `@stitchwire/client/contracts`: no `@types/node`, only ES2022 + DOM.
  await Bun.write(
    join(scratch, 'browser-consumer.ts'),
    `import {
    AuditStatusSchema,
    BrokerHealthSchema,
    brokerHealthUrl,
    classifyWireFailure,
    ClientErrorCodeSchema,
    FleetConfigStateSchema,
    FleetEditionStatusSchema,
    FleetNodeStatusSchema,
    isPlannedStreamEnd,
    isTopicAuthorized,
    isTopicInNamespace,
    LaneStatusSchema,
    MAX_EVENT_BYTES,
    SERVICE_MAX_RESPONSE_BYTES,
    parseServiceDeclaration,
    parseTopicDescriptor,
    PeerResultSchema,
    ServiceDeclarationSchema,
    ServiceFailureCodeSchema,
    StatusResultSchema,
    streamEndReasonOf,
    TopicDescriptorSchema,
    TopicProfileSchema,
    type BrokerHealth,
    type StatusResult,
    type WireFailureClassification,
  } from '@stitchwire/client/contracts';
  import {
    expandFleetSourceManifest,
    FleetManifestSchema,
    FleetSourceManifestSchema,
    FleetTopicRuleSchema,
    type FleetManifest,
    type FleetSourceManifest,
  } from '@stitchwire/client/fleet';
  import { product } from '@stitchwire/client/product';
  const described: { id: 'stitchwire'; publicKeys: Readonly<Record<string, string>> } = product;
  void described;
  const sourceManifest: FleetSourceManifest = FleetSourceManifestSchema.parse({});
  const expandedManifest: FleetManifest = expandFleetSourceManifest(sourceManifest);
  void FleetManifestSchema; void FleetTopicRuleSchema; void expandedManifest;
  const health: BrokerHealth = BrokerHealthSchema.parse({});
  const limits: number[] = [MAX_EVENT_BYTES, SERVICE_MAX_RESPONSE_BYTES];
  void limits;
  const status: StatusResult = StatusResultSchema.parse({});
  const classified: WireFailureClassification | undefined = classifyWireFailure(new Error('x'));
  const plannedBrowser: boolean = isPlannedStreamEnd(new Error('x'));
  const reasonBrowser = streamEndReasonOf(new Error('x'));
  void health; void status; void classified; void plannedBrowser; void reasonBrowser;
  void AuditStatusSchema; void LaneStatusSchema; void FleetNodeStatusSchema;
  void FleetEditionStatusSchema; void FleetConfigStateSchema; void PeerResultSchema;
  void ClientErrorCodeSchema; void ServiceFailureCodeSchema; void ServiceDeclarationSchema;
  void TopicDescriptorSchema; void TopicProfileSchema; void parseServiceDeclaration;
  void parseTopicDescriptor; void isTopicInNamespace; void isTopicAuthorized; void brokerHealthUrl;
  `,
  );
  await run(
    [
      'bun',
      'add',
      '--dev',
      '--ignore-scripts',
      `@types/node@${rootManifest.devDependencies['@types/node']}`,
    ],
    scratch,
  );
  console.log(
    await run(
      [
        'bun',
        resolve(root, 'node_modules/typescript/bin/tsc'),
        '--noEmit',
        '--strict',
        '--types',
        'node',
        '--module',
        'NodeNext',
        '--moduleResolution',
        'NodeNext',
        '--target',
        'ES2022',
        'consumer.ts',
      ],
      scratch,
    ),
  );
  await run(
    [
      'bun',
      resolve(root, 'node_modules/typescript/bin/tsc'),
      '--noEmit',
      '--strict',
      '--types',
      'node',
      '--module',
      'ESNext',
      '--moduleResolution',
      'Bundler',
      '--target',
      'ES2022',
      'consumer.ts',
    ],
    scratch,
  );
  // Browser-only check: `--types` empty and `--lib ES2022,DOM` proves `/contracts` needs no `@types/node`.
  await run(
    [
      'bun',
      resolve(root, 'node_modules/typescript/bin/tsc'),
      '--noEmit',
      '--strict',
      '--types',
      '--lib',
      'ES2022,DOM',
      '--module',
      'ESNext',
      '--moduleResolution',
      'Bundler',
      '--target',
      'ES2022',
      'browser-consumer.ts',
    ],
    scratch,
  );
}
