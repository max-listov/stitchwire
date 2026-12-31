# @stitchwire/client

Optional typed Node/Bun client for the current StitchWire local Unix door (Node 22.3.0+ and Bun
1.4.4+). One agent per machine owns the broker connections. This package starts no daemon, opens
no network listener, reads no token file and retries nothing automatically. Importing it does not
start an agent: it talks to the one already running on the machine.

Direct HTTP-over-Unix access to the `0600` local door requires no SDK and no StitchKit.
`@stitchwire/client/contracts` is browser-safe and requires only `zod`. Installing the
`@stitchwire/client` transport SDK from npm requires its `stitchkit` and `zod` peer dependencies
(see `package.json` for the supported peer ranges):

```sh
bun add @stitchwire/client stitchkit zod
# or
npm install @stitchwire/client stitchkit zod
```

For offline verification or local development, build and test a local tarball with
`bun run check:client-package` from the repository root and install the packed archive path.

```ts
import { createWireClient, defaultWireSocketPath } from '@stitchwire/client';

// The agent's default door; a remote caller's input never chooses this path.
using wire = createWireClient({ socketPath: defaultWireSocketPath() });
const result = await wire.invokeService({
  to: 'worker',
  service: 'example.catalog',
  revision: '1',
  operation: 'lookup',
  payload: JSON.stringify({ key: 'example' }),
  timeoutMs: 2_000,
});
if (result.outcome.status === 'failure') {
  // Unknown delivery is not evidence that the owner did not execute the operation.
  console.error(
    result.outcome.code,
    result.outcome.delivery,
    result.outcome.transportCause,
    result.outcome.retryAfterMs,
  );
} else {
  // Receipt is not domain success. Validate status and payload with the OWNER client/schema.
  console.log(result.outcome.httpStatus, result.outcome.payload);
}
```

`defaultWireSocketPath()` resolves `~/.local/state/stitchwire/agent.sock` for account
installations (macOS and non-root Linux) or `/var/lib/stitchwire/state/agent.sock` for Linux
machine services (`kind: 'machine'`) unless `STITCHWIRE_AGENT_SOCKET` or `STITCHWIRE_STATE_DIR`
is set; it does not probe for a running agent.
The service above is an example, not an install command.
The agent, owner binding and service-read or exact operation grants must already be provisioned by
the operator.

## API

- `invokeService({to, service, revision?, operation, payload, timeoutMs}, {signal?})`: generic operation, separate transport outcome and opaque owner JSON.
  With `revision` only that exact revision answers. Without it the one that stands on the target does, and a
  `timeoutMs` above its limit is shortened to it.
- `serviceDescriptorFromContract(contract, policy)`: derives operation ids, exact static paths and stream transport
  facts and the required `read` or `write` effect from each owner endpoint. Set `responseBytes`
  to a map of operation names to byte limits for exceptions to the 262144-byte default.
- `serviceBindingLimitsFromDescriptor(descriptor)` (also exported from `@stitchwire/client/contracts`): computes
  `{ maxInflight, limits, streamLimits? }` for an owner's `ServiceDeclaration` directly from a validated
  `ServiceDescriptor`, keeping unary `limits` within `ServiceLimitsSchema` (`<= 1 MiB`, `<= 30 s`) while
  populating `streamLimits` (`responseBytes <= 2 GiB`, `lifetimeMs <= 900 s`) whenever the descriptor declares
  streaming operations.
- `createServiceCallQueue({ descriptors?, limitOf?, maxConcurrent?, maxWaiting?, maxWaitMs?, onObserve? })` and
  `withServiceCallQueue(client, options)`: process-local cancellable FIFO queue sharing one admission core across
  `queue.run({ to, service, operation?, traceId? }, work, { signal? })`, `queue.invoke(...)`, and `queue.wrap(client)`.
  Bounds simultaneous work per `(to, service)` pair to each descriptor's `maxInflight` and/or an optional global
  `maxConcurrent` ceiling so bursts wait locally instead of hitting `capacity` on the target node.
  - **When to use `run` vs `wrap`:** with a StitchKit contract client (`createClient` + `createServiceFetch`), always
    put `queue.run({ to, service }, () => contractClient.op(...), { signal })` **around** the call rather than
    wrapping the underlying `WireClient` inside `fetch`. A StitchKit client starts its per-request timeout before
    calling `fetch`, so waiting inside `wrap` consumes the request timeout while queued; `run` starts the client
    timeout only after a slot is acquired. Use `queue.wrap(client)` / `queue.invoke(...)` for direct
    `WireClient.invokeService` callers without an outer client timeout. Calling a `queue.wrap(client)` on the same
    `(to, service)` lane while that slot is actively held inside `queue.run` counts the held slot once without
    deadlocking; while holding an active slot, calling another lane that has a free slot proceeds immediately,
    and if no slot is free it fails immediately with `capacity` (`not-sent` / `not-dispatched`) instead of
    deadlocking. Background work spawned inside `queue.run` that runs after `run` settles is queued normally.
  - **Refusals and cancellation:** in `queue.run`, wait cancellation (`signal`), full queue (`maxWaiting`) and wait
    expiry (`maxWaitMs`) reject with `WireClientError` (`code: 'cancelled' | 'capacity'`, `delivery: 'not-sent'`,
    recognized by `classifyWireFailure`) without calling `work`. In `queue.invoke` / `queue.wrap`, those same queue
    refusals resolve as a failed `ServiceInvokeResult` (`delivery: 'not-dispatched'`). Errors thrown synchronously or
    rejected by `work` always release the slot; errors thrown or rejected by `onObserve` are isolated so telemetry
    never replaces a confirmed reply or transport error.
- `createWireClientPool({ clientOptions?, createClient?, idleCloseMs? })`: shares one `WireClient` per Unix socket
  path so callers share a single admission budget. `acquire(socketPath?)` returns `{ client, release }` and closes
  idle unpinned clients after `idleCloseMs` (default `60_000`, `0` or `null` disables idle eviction); `get(socketPath?)`
  returns a pinned shared client until `pool.close(socketPath?)`. If a holder calls `client.close()` directly, the pool
  evicts the closed entry immediately so subsequent callers receive a fresh client.

```ts
import { createWireClient, createWireClientPool, serviceBindingLimitsFromDescriptor, withServiceCallQueue } from '@stitchwire/client';

const pool = createWireClientPool({
  createClient: (opts) =>
    withServiceCallQueue(createWireClient(opts), {
      descriptors: [catalogDescriptor],
      maxWaitMs: 5_000,
    }),
});
const lease = pool.acquire();
try {
  const reply = await lease.client.invokeService({
    to: 'worker',
    service: catalogDescriptor.service,
    operation: 'lookup',
    payload: JSON.stringify({ key: 'example' }),
    timeoutMs: 2_000,
  });
  console.log(reply.outcome.status);
} finally {
  lease.release();
}
// Owner declaration limits from the same descriptor:
const bindingLimits = serviceBindingLimitsFromDescriptor(catalogDescriptor);
```
- `createServiceFetch(wire, {to, descriptor, baseUrl, revision?})`: injected owner ClientFetch. Virtual
  paths select only declared operations; unary and contract-stream responses share this adapter,
  with no network fallback or automatic grants. Request bodies are consumed only up to the
  operation's byte ceiling. `WireServiceError.outcome` preserves delivery certainty, refusal,
  retry hint and diagnostic, while `WireServiceError.transportCause` exposes the validated route
  cause directly.
  **Retries with StitchKit `createClient`:** a StitchKit contract client retries failed `read` operations up to
  three times and never retries `write` operations (always one attempt). For unary operations, `createServiceFetch`
  sets an own `retryable: false` property on `WireServiceError` only when `classifyWireFailure` classifies the
  failure as both `permanence: 'permanent'` and `delivery: 'not-dispatched'` (`denied`, `unsupported`,
  `invalid-request`), so StitchKit stops after one attempt instead of repeating refused reads. Transient failures
  (`offline`, `capacity`, `timeout`, `unavailable`), unknown-delivery failures, and **all stream failures** omit
  `retryable` so reads keep retrying transient outages and live streams keep continuing across byte limits or
  temporary policy refusals.
  `revision: 'any'` lets machines updated at different times go on answering each other: the target
  serves the call by the revision it has. Read answers tolerantly then. An operation the target does not
  have is still `unsupported`. The default, `'exact'`, asks for the revision of `descriptor`. Update every
  broker and agent on the way before turning it on: a release that does not know a call without a
  revision leaves it unanswered until the timeout.

- `createServiceIngress({descriptor, handler, bodyTimeoutMs?})` (exported from `@stitchwire/client/server`): the owner's side of the same door. It returns a fetch
  handler for the node's envelope POST; the owner serves it on its Unix socket. Anything the descriptor
  does not declare (another service or revision, an unknown operation, `v` other than 1, a body that is
  not JSON or a payload past the operation's `requestBytes`) is answered HTTP 400 `{"error":"invalid-request","detail":"…"}`
  and never reaches `handler`. Everything else reaches `handler` as `POST <operation path>` with the payload
  as its JSON body and the node's cancellation on `request.signal`.
  `bodyTimeoutMs` (integer, 1 to 30000) is the deadline for reading the envelope: a body not complete
  by then is cancelled and answered 400 `invalid-request` ("service envelope was not read within its
  deadline") without calling `handler`. It defaults to the longest budget the descriptor declares (a
  stream operation counts its `lifetimeMs`), since the node refuses a call longer than its operation's
  budget. It ends when the envelope is read: `handler`, streamed responses and the node's cancellation
  on `request.signal` are not under it. Create the ingress once per descriptor, not per request.
- `serviceCaller(context)` (exported from `@stitchwire/client/server`): `{caller, operation, id, traceId, device, process}` of the request `createServiceIngress` built,
  `undefined` for any other request, including a copy or clone of one and a request carrying the same
  headers. `context` is the StitchKit endpoint context (a handler, `authorize`, `beforeHandle` or `onError`);
  the value travels in StitchKit's `defineRequestIngress` channel. `process` (`CallerProcess | null`) carries
  kernel-verified `{pid, uid, executable, name, pidVersion?}` read by the calling node's Unix door on wire
  protocol version 2 (`null` for paired devices or protocol-1 peers) and cannot be forged via headers or JSON.
  Under `root` or the agent's own OS user (which owns `node.json`), or for interpreter binaries (`bun`, `node`,
  `python`), the hard cryptographic boundary remains the node (`nodeId`).

The node agent dispatches only to an owner socket that is `0600` in a directory no other user can enter. Bind
it with StitchKit's `bindUnixSocket` (`stitchkit/files`, 0.123.4 or later), which makes the socket `0600` from the
moment it exists: `bindUnixSocket({ path, mode: 0o600 }, (unix) => Bun.serve({ unix, fetch: ingress }))`, or
`createServer({ unix: { path, mode: 0o600 }, … })` for a StitchKit server. A socket takes the process umask at
bind, so a `chmod` after `listen` leaves it on disk with the wider mode until the `chmod` runs, and the node agent
or a release check that finds it then refuses it.

An owner package can publish the non-authorizing `{descriptor, baseUrl}` composition. The descriptor
already carries the exact static route derived from the owner contract; consumers do not repeat it.
The application supplies only the operator-selected target and the already configured Wire client:

```ts
import { createWireClient, defaultWireSocketPath } from '@stitchwire/client';

using wire = createWireClient({ socketPath: defaultWireSocketPath() });
const result = await wire.invokeService({
  to: 'worker',
  service: 'example.catalog',
  revision: '1',
  operation: 'lookup',
  payload: JSON.stringify({ key: 'example' }),
  timeoutMs: 2_000,
});
```

The source checkout's `examples/service/run.ts` includes the actual owner
contract, StitchKit typed client, two brokers, agents, binding and negative authorization gate.
Its owner client uses `createServiceFetch`; this lower-level snippet assumes that setup exists.

An owner's installer checks the declaration file it is about to write with `parseServiceDeclaration(value)`,
which returns `{ok: true, value}` or `{ok: false, detail}`. The node agent runs this same function on every
declaration file it polls, so the schema verdict and its one-line reason are the node's, with no copy of the
contract on the owner's side. The node also refuses a service outside its granted namespaces or colliding with a
binding it already has; the function does not know the node, so those two checks are made by the node (or by
`stitchwire config validate service <path> --node <node.json>`). The package also exports `ServiceDeclarationSchema`, `ServiceBindingSchema`,
`ServiceDescriptorSchema`, `ServiceLimitsSchema` and the limits `SERVICE_MAX_REQUEST_BYTES`,
`SERVICE_DEFAULT_REQUEST_BYTES`, `SERVICE_MAX_RESPONSE_BYTES`, `SERVICE_MAX_TIMEOUT_MS`,
`SERVICE_MAX_INFLIGHT`, `SERVICE_MAX_DECLARATION_BYTES` and `SERVICE_MAX_DESCRIPTOR_BYTES`. A route path
(an operation's `path`, a binding's `endpointPath`) starts with `/`, has no empty, `.` or `..` segment and no
trailing `/`. The same schema check is available without writing a file: `stitchwire config validate service <path>`.

The metadata does not grant access, select a Unix socket or allow an arbitrary remote path.
Agent policy stores the owner `descriptorPath`; broker and target replicas grant service-wide reads
or exact operations.
Owner clients may wrap a `WireServiceError`; delivery certainty remains on the typed cause and
must not trigger replay when it is `unknown`.

The SDK takes StitchKit and Zod from the consumer as peers (the supported ranges are in its package manifest): its schemas are handed to StitchKit, so both must be the consumer's one copy. StitchKit owns Unix I/O, contract stream
framing/terminal validation and pull-driven response bodies. Wire adds routing credit, cancellation
and total transport budgets without parsing the owner's domain frames.
Wire owns protocol decoding and failure mapping; it never starts a daemon. Internal framework
types do not leak into the public declarations. Packed NodeNext checks run without skipLibCheck.

- `call({ to, argv, stdin?, timeoutMs? }, { signal? })`: complete typed result, including refusal and `transportCause`.
- `status({ signal? })`: roster, declared profiles and local runtime health; no polling. Each node in
  `nodes` carries an optional broker-observed `country` (ISO 3166-1 alpha-2 uppercase code or `null`,
  resolved offline from the peer IP at broker admission without exposing raw IPs; merged across brokers
  so differing values resolve to `null`). A lane that
  is not connected carries `lastFailure` — the transport message, its timestamp and whether it is
  terminal. `events.localDelivery` optionally reports cumulative `{ accepted, dropped }` counts for
  local event queues. The client requires the complete runtime observation of its own door revision,
  including logical event readers and separately sampled lane handle counts; a mixed client/runtime
  revision fails explicitly.
- `peerObservation({ to, route?, mode? }, { signal? })`: native observation or explicit outcome.
- `brokerHealth({ lane }, { signal? })`: one broker's whole `/health` snapshot, read by the agent over
  its own lane named `lane` in `node.json` — how an application off the broker's machine reads the
  roster without a node credential. `{ status: 'read', lane, health }`, or `{ status: 'unavailable',
  lane, reason, detail }` with `reason` one of `unknown-lane`, `offline`, `refused` (the broker refuses
  an outer node, and says why in `detail`) or `failed`. Requires an agent and brokers of the release
  that added it.
- `publish({ topic, bootId, seq, data, observedAt?, cursor? }, { signal? })`: acknowledgement; disconnected lanes receive bounded pre-dispatch grace, and offline door publishes include an additive `localDelivery?: { accepted, dropped }` summary distinguishing local queue acceptances from full-queue drops.
- `stream({ to, profile, args?, stdin?, cursor?, timeoutMs? }, { signal? })`: lazy `WireFeed`.
- `subscribe({ topic, resume?, lifecycle? }, { signal? })`: lazy `WireFeed`, no implicit SDK reconnect/resync.
- `follow({ topic }, { producer?, minPauseMs?, maxPauseMs?, silenceTimeoutMs?, onPermanentFailure?, signal? })`: a subscription that outlives its
  connection. Besides `event` and `gap` it yields `state` (`opening`, `ready`, or `waiting` with the
  `problem` and the pause before the next attempt) and `missed`, the range lost between two connections.
  It restores nothing: read the owner's state again at each `ready`. Pass `silenceTimeoutMs` to detect a
  live subscription whose publisher stopped sending and reconnect automatically, and
  `onPermanentFailure: 'stop'` (default `'wait'`) to terminate immediately on permanent refusals via
  `classifyWireFailure`.
- `followServiceStream(open, { minPauseMs?, maxPauseMs?, silenceTimeoutMs?, onPermanentFailure?, onComplete?, onError?, signal? })`:
  continues a typed service stream returned by `open(signal)` (`AsyncIterable<T>`) across planned
  `lifetimeMs` rotations (`plannedEnd: true`), post-progress `limit` byte ceilings (refused when 0 complete
  items arrived), live silence (`silenceTimeoutMs`), and transient transport failures while leaving cursor
  ownership with the caller. The next `open(signal)` runs strictly after the caller consumes the last
  yielded item. Unrecognized non-Wire errors stop unless `onError` decides `'rotate' | 'retry' | 'stop'`.
  Use browser-safe `isPlannedStreamEnd(error)` and `streamEndReasonOf(error)` (also exported from
  `@stitchwire/client/contracts`) to inspect planned stream boundaries structurally across SDK copies
  without matching English error text.
- `close()` / `Symbol.dispose`: abort all active work and close idle connections.

`WireFeed` is an async iterator with `close()`. Start reading with `next()` or `for await`.
It permits only one pending `next()`. Breaking the loop, `return()`, abort or client close
releases the socket, including while waiting on a quiet topic. `close()` is synchronous;
await a pending read's rejection or `return()` when cleanup completion matters.

```ts
const feed = wire.stream({ to: 'worker', profile: 'declared-logs', timeoutMs: 30_000 });
for await (const item of feed) {
  if (item.kind === 'chunk') console.log(new TextDecoder().decode(item.data));
  else if (item.kind === 'error') console.error(item.frame.failure, item.frame.refusal);
  else console.log(item.frame.reason, item.frame.cursor);
}
```

Stream items are `chunk | end | error`; event items are `event | gap | error` and,
when requested with `lifecycle: true`, `subscription`. The item TYPE follows that option:
without it `subscribe` returns `WireFeed<EventFlowItem>`, so a data-only reader has no
`subscription` case to write and a member added to the full union does not move its
exhaustive `switch`. The narrowing applies only where the option's value is known at the
call site — a `boolean` variable or a whole `SubscribeRequest` value widens to
`WireFeed<EventItem>`, because narrowing those would be a claim about runtime the call
site cannot support. A `subscription` frame arriving on a feed that did not request one
is refused as `invalid-response` rather than delivered.
Each preserves its validated `frame`. Payload items additionally expose decoded `Uint8Array`
`data`. A gap, including `nextBootId`, is delivered to the consumer. The owner decides when
and how to fetch a snapshot or resume a durable journal; this package does not invent it.

`subscribe` validates continuity across frames with constant memory for the topic's single
declared producer. A fresh feed anchors at its first observed sequence, not necessarily zero.
A resumed feed starts after its supplied cursor. Range gaps account for missing sequences;
resume uncertainty at or behind the cursor does not move it. A boot-change names the only
allowed successor; its old range is broker high-water, not delivered position. Old-boot tail
may arrive from another lane until the successor begins. A named successor can be empty or
start mid-epoch. Duplicate/skipped events, changed producer/subscription and unnamed boot
changes throw `invalid-response`. The SDK does not reconnect, replay or fetch owner state.

The current SDK requires `failure`, `refusal`, `retryAfterMs` and nullable `transportCause` on
refusal-bearing wire envelopes and rejects missing or contradictory classifications.
`transportCause` is the shared machine
classification for route loss; raw-door clients branch on it rather than parse `detail` text.
See the source checkout's `docs/architecture/client-composition.md` for the two owner-client
recipes and `docs/architecture/sdk-adoption.md` for the exact distribution procedure.

## Broker health, contracts, topic helpers and drop-in declarations

Import `MAX_EVENT_BYTES` and `SERVICE_MAX_RESPONSE_BYTES` from `@stitchwire/client/contracts`
to budget UTF-8 payloads. A topic can set a smaller `maxEventBytes`. Count the encoded bytes
of the serialized data, including any application framing.

- **Broker `/health` reader:** `brokerHealthUrl(laneUrl)` converts `ws://`/`wss://`/`http://`/`https://` lane URLs to `/health` under the one lane rule the agent and enrollment apply: no credentials, query or fragment, and plain `http:`/`ws:` only to loopback (`127.0.0.0/8`, `::1`, `localhost`), so `readBrokerHealth` does not read a remote broker over plain text. `readBrokerHealth(laneUrl, options?)` performs a bounded GET (`8s` default timeout, `8 MiB` default cap, `redirect: 'error'`, strict UTF-8) validated by `BrokerHealthSchema`; a body that is not JSON is `invalid-response` with the parse error as its cause. A broker gives the whole snapshot only to a reader on its own machine that no proxy relayed; anyone else is answered `{ ok, withheld: true, brokerVersion, fleet: { latest }, bundle: { serial } }`, which `readBrokerHealth` refuses as `permission` — read the snapshot with `brokerHealth({ lane })` instead. `readBrokerLiveness(laneUrl, options?)` reads either answer under the same rules and returns only `{ ok, withheld, brokerVersion, fleet: { latest }, bundle? }`. A broker of an earlier release that writes no `transport`, `application`, `bundle` or `admission` block is read without it: those fields are optional in `BrokerHealth`.
- **Browser-safe contracts (`@stitchwire/client/contracts`):** zero `node:*`, `stitchkit`, `process` or `Buffer` dependencies — exports forward-compatible Zod readers of `/status` and `/health` (`StatusResultSchema`, `BrokerHealthSchema`, `CountryCodeSchema`, `AuditStatusSchema`, `LaneStatusSchema`, `FleetNodeStatusSchema`, `FleetEditionStatusSchema`, `FleetConfigStateSchema`), `PeerResultSchema` (it drops fields it does not know, while its values stay closed), authoring schemas (`ServiceDeclarationSchema`, `TopicDescriptorSchema`, `TopicProfileSchema`, `ServiceBindingSchema`, `ServiceDescriptorSchema`), failure code enums (`ClientErrorCodeSchema`, `ServiceFailureCodeSchema`), exhaustive failure classification (`classifyWireFailure`, `SERVICE_FAILURE_CLASSIFICATION`, `CLIENT_ERROR_CLASSIFICATION`, `WIRE_FAILURE_CLASSIFICATION`, `STREAM_TERMINAL_REASON_CLASSIFICATION`, `CANCELLATION_ORIGIN_CLASSIFICATION`) and pure helpers (`brokerHealthUrl`, `parseServiceDeclaration`, `parseTopicDescriptor`, `isTopicInNamespace`, `isTopicAuthorized`).
- **Failure classification and error chain inspection:** `classifyWireFailure(input, maxDepth?)` answers delivery certainty (`not-dispatched | received | unknown`), permanence (`transient | permanent | cancelled`), retryability (`safe | idempotent-only | do-not-retry`), `backpressure`, `side` (`caller | local-agent | transport | target | policy`) and `retryAfterMs` across `WireServiceError`, `WireClientError`, `ServiceOutcome` (including owner HTTP `429`/`5xx` answers as `received`, never `safe`, and HTTP `501`/`505` as `permanent`), `call()` results, stream items/frames (reporting `not-dispatched` only when refused before opening or before execution, never on mid-stream revocation or post-chunk errors) and event/publish failures. `safe` is returned only when transient AND `delivery === 'not-dispatched'`; non-caller cancellations (`broker-shutdown`, `agent-shutdown`, `lane-disconnect`, `target-disconnect`, non-caller deadlines) classify as `transient` (`idempotent-only` on `unknown` delivery) while caller cancellations stay `cancelled`. `extractWireServiceError(error)`, `extractWireClientError(error)`, `wireErrorCode(error)` and `classifyWireFailure(error)` walk `.cause` safely — cycle-guarded, 16 links deep by default, ignoring `AggregateError.errors`, matching structurally across duplicate or newer minor copies of `@stitchwire/client` (additive fields and unknown future codes are recognized cautiously and never marked `safe`, while foreign lookalikes are rejected), and never throwing on hostile getters or `Proxy` traps.
- **Local path discovery:** `defaultProgramFolders(options?)`, `defaultConfigDir(options?)`, `defaultStateDir(options?)`, `defaultWireSocketPath(options?)`, `defaultNodeConfigPath(options?)`, `defaultServiceDropInDir(options?)` and `defaultEventDropInDir(options?)` resolve StitchWire's `programFolders` layout: `<home>/.config/stitchwire/node.json` and `<home>/.local/state/stitchwire/agent.sock` for account installations (`kind: 'user'`), and `/etc/stitchwire/node.json` and `/var/lib/stitchwire/state/agent.sock` for Linux machine services (`kind: 'machine'`, the default for a root process on Linux with its own home). Pass `kind: 'machine'` or `homeDir` to select either explicitly. A unit that serves the door elsewhere names that path as `agentSocket` in its `node.json`, and its consumers pass the same path as `socketPath` (or `STITCHWIRE_AGENT_SOCKET`). `STITCHWIRE_AGENT_SOCKET`, `STITCHWIRE_STATE_DIR` and `STITCHWIRE_CONFIG_DIR` are read at call time, verbatim, and must be absolute paths without embedded NUL bytes (a relative path or embedded NUL is a `RangeError`: a relative path would resolve against each process's own working directory); an empty one counts as unset. An agent whose `node.json` names another `agentSocket` is reached only there. Only a file named `node.json` has default drop-in directories (`services.d/`, `events.d/` beside it). This package never reads `node.json` or broker tokens.
- **Drop-in declarations without touching `node.json`:** `writeServiceDeclarationFile`, `removeServiceDeclarationFile`, `writeTopicDescriptorFile` and `removeTopicDescriptorFile` validate the owner's value against the agent's exact schemas and atomically write it as given (no defaults filled in) as a `0600` file in the `services.d/` or `events.d/` directory. A directory the SDK creates is `0700`; an existing one is used as it is and must be owned by the writer and not writable by group or others, or the write is refused; the agent reads it on its next poll, with no `node.json` edit and no restart. Requirements: an agent of runtime 0.57.0 or newer (an older one reads no drop-in directory); the writer runs as the agent's user (the agent reads only files owned by its own uid and writable by nobody else); a `node.json` that sets `services.dropInDir`/`events.dropInDir` must be matched by passing `dropInDir`; `dropInDir` and `configPath` must be absolute paths (a relative one is `invalid-request`). A written file is not yet a loaded declaration: confirm it in `status()` — `services.declarations.descriptors` / `events.declarations.descriptors` list each file by `path` with its `state`, and `refused` names one the node will not serve. Failures: `invalid-request` (bad name or value), `limit` (size), `permission` (access denied, or a directory/file the agent would refuse), `transport` (any other filesystem failure: no space, read-only filesystem, I/O).

## State of the local agent without polling

`client.followState()` yields a complete snapshot on connection and after every real change: brokers,
nodes and the lanes that see them, declarations and their refusals, the edition of the fleet policy.
An idle machine sends nothing. While the agent restarts the feed says `door-unavailable` and goes on by itself.

`nodes[].online === false` says that no broker sees the machine now. It is a hint and no permission to
take over its work: a machine that sleeps or lost its network may still be running.

## Large file transfer

Unary JSON service requests are bounded at 1 MiB. For larger files (tens or hundreds of MiB),
`@stitchwire/client` provides typed helpers built on StitchWire service streams and StitchKit's
chunked upload and managed-file primitives:

- `fileTransferOperations(overrides?)`: declares the four standard service operations (`file.download`
  stream plus `file.upload.init`, `file.upload.part`, `file.upload.finalize` unary calls) for a
  service descriptor.
- `createFileTransferClient(wire, { to, service, revision?, descriptor?, downloadTimeoutMs?, operations? })`:
  - `downloadFile({ destinationPath, request?, operation?, maxBytes?, timeoutMs?, signal?, onProgress? })`:
    streams `SWFT` v1 frames over a backpressured service stream, verifies SHA-256 and byte count in
    one pass, and writes atomically through StitchKit's `createManagedFileBoundary().write()`.
    When `timeoutMs` is omitted, defaults to `downloadTimeoutMs`, the download operation's
    `lifetimeMs` from `descriptor` (when supplied), or the protocol stream lifetime ceiling
    (`900_000` ms) instead of the client's 30 s unary default. Corrupted, truncated, aborted,
    disconnected or mid-flight revoked transfers fail before the destination file is published.
  - `uploadFile(sourcePath, request, options?)`: uploads via StitchKit's `uploadInChunks` (base64
    chunks sized within the 1 MiB unary JSON ceiling, including 0-byte files), retrying transient
    transport/timeout failures while never retrying `denied` or `cancelled`.
- `createFileStreamResponse(source, options?)` (exported from `@stitchwire/client/server`): owner-side helper returning a `Response` that streams
  a local file as `SWFT` v1 frames (`header`, `data`, `trailer`) with one-pass SHA-256 calculation.
- `createFileUploadReceiver({ stagingDir, destinationDir?, maxBytes, chunkBytes?, staleAfterMs?, sweepIntervalMs?, onSweepError?, onCommit? })` (exported from `@stitchwire/client/server`):
  owner-side upload handler backed by StitchKit's `createChunkSpool` scoped per caller identity
  (`node:<caller>` or `device:<caller>`), with scheduled stale-spool sweeps (reporting background
  errors via `onSweepError` without unhandled rejections), per-`uploadId` serialized `finalize`,
  idempotent retries of lost `part` and `finalize` replies, explicit failure on corrupted/unreadable
  completion receipts, rollback on `onCommit` failure, and `FileUploadRejection` for typed HTTP
  refusals. Because the service can crash between `onCommit` succeeding and the durable completion
  receipt being written, a caller retry with the same `uploadId` can invoke `onCommit` again;
  `onCommit` must recognize `upload.uploadId` idempotently.
- `WireFileTransferError`: typed error carrying `code` (`denied`, `cancelled`, `timeout`, `integrity`,
  `truncated`, `limit`, `rejected`, `transport`, `invalid-response`, `unavailable`) and `cause`.

## Devices

`client.devices.invite({ nodes, permissions, lane, url })`, `.list({ lane })` and `.revoke({ device, lane })`
let a phone in with a key of its own and put it out again: the source checkout's `docs/architecture/devices.md`.
`link` of an invitation is the text of the QR code, and a secret until it is used. `list()` reports
`lastSeenAt` and `permissions` per device and per broker; `permissions` defaults to unrestricted on
a new device (`null` names unrestricted explicitly, required with `forDevice` when no connected
broker holds the device) and can narrow a device to specific permission names (for example
`['read']`). A service opens to devices by `devices` in its declaration (with optional per-scope
`permission`, defaulting to `operation.effect`), and its handler reads `serviceCaller(...).device`.

## Node identity

A node's id is answered without reading `node.json`, which holds the node's broker tokens. On the
machine: `(await wire.status()).nodeId`. From another machine, run the CLI there (over SSH):
`stitchwire status --json` prints the running agent's status, `nodeId` included; with the agent
stopped, `stitchwire config inspect node <path>` prints the file's `nodeId` with credentials as
digests only. Neither answer carries a token.

## Connect the machines of one person

`@stitchwire/client/connect` is a separate entry for an application that already reaches the machines of
its user, as a rule over SSH. One call gives them a fleet of their own, without a domain, a certificate or
a file to carry, and the rights that the application needs between them. Every call may be repeated, and a
further machine is added by the same call.

```ts
import { connectMachines } from '@stitchwire/client/connect';

const outcome = await connectMachines({
  here: { name: 'laptop', run: runHere },
  others: [{ name: 'server', addresses: ['server.example'], run: runOverSsh }],
  access: { commands: { app: { bin: '~/.local/bin/app' } } },
});
```

- `run({ script, signal, onOutput })` executes a `bash` script given on stdin and resolves with
  `{ exitCode }`. It rejects when the way to the machine breaks.
- `access` holds `commands`, `streams`, `serviceNamespaces` and `serviceDeclarations`, checked by
  `ConnectAccessSchema`. They hold in both directions, and a call only adds to what is there.
- The outcome is `connected` when each machine answered every other, else `incomplete`. A connected machine
  carries `runtime` with `agentSocket` and `agentProcess`: the file and the first argument of the process
  every incoming command descends from. A failed one carries `failure` with a code of `ConnectCodeSchema`
  and a sentence for a person.
- `onEvent` reports each step on each machine. Aborting `signal` ends the call as `cancelled`; the next one
  goes on from there.

## Enrollment contract

`@stitchwire/client/enrollment` is a separate entry with the schemas and types of node
enrollment: node and admission requests, operations, phases, failure codes, material and the
result of `stitchwire enroll`, plus the request and result of a fleet operator's admission entry.
An orchestrator builds requests and parses results with these exports instead of a hand-written
copy, so a contract change surfaces at its type check rather than as `invalid-request` on the
target. It is contract only: no runtime, credentials or execution. The main entry does not
include it.

```ts
import { EnrollmentNodeRequestSchema, EnrollmentResultSchema } from '@stitchwire/client/enrollment';
```

## Fleet store contract

`@stitchwire/client/product` describes StitchWire to an application that installs it: `product` holds the
id, label, repository, command and the public keys its releases are signed with (SPKI PEM by key id). It
is data without imports, so a browser can load it.

`@stitchwire/client/fleet` is a separate contract-only entry (zero Node/Bun I/O, `zod` only) exporting the canonical schemas of the local-first operator fleet store (`fleet-access.json`, `fleet-replicas.json`, `fleet-trust.json`) — `FLEET_STORE_FILES`, `FleetSourceManifestSchema` (authored source files, including optional `roles`, `@<role>` subscribers and `topicRules`), `FleetManifestSchema` (signed bundle edition without `roles` or `topicRules`), `FleetRoleSchema`, `FleetRoleAccessSchema`, `FleetRoleNameSchema`, `FleetRoleRefSchema`, `FleetSubscriberSchema`, `FleetTopicRuleSchema`, `FleetTopicRuleTemplateSchema`, `expandFleetSourceManifest`, `FleetInventorySchema`, `FleetReplicaSchema`, `FleetTrustFileSchema`, `AdmissionMarkerSchema`, `FleetBundleSchema` — plus pure consistency helpers (`hasEnrollingReplicas`, `fleetManifestMatchesBundle`, `sameAddresses`). External orchestrators and backup tools validate operator store files against these schemas without maintaining copies.

```ts
import { FleetInventorySchema, FleetSourceManifestSchema, FleetTrustFileSchema } from '@stitchwire/client/fleet';
```

## Quiet subscription readiness

```ts
for await (const item of wire.subscribe({ topic: 'example.changes', lifecycle: true })) {
  if (item.kind === 'subscription') {
    console.log(item.frame.subscriptionId, item.frame.subscriptionState, item.frame.lanes);
  } else if (item.kind === 'event') {
    console.log(item.data);
  } else if (item.kind === 'error') {
    console.error(item.frame.failure, item.frame.refusal);
  } else {
    console.log(item.frame.reason);
  }
}
```

`opening` proves local logical admission with no acknowledged broker lanes; `ready`
proves admission on the named lanes for this handle. HTTP headers/keepalive do not
confirm admission. Losing every acknowledged lane returns `opening`; a broker reconnect
ACK restores `ready` without a domain event. These transitions do not prove producer
presence, data freshness or domain validity. A consumer may clear an earlier transport
error on `ready`, never a payload error. Guard callbacks by the consumer's own generation.

This observation requires runtime 0.39.2 or newer supporting Door 5. An unsupported
request fails explicitly; the SDK never retries without lifecycle. Broker/agent rollout
is coordinated by the operator before consumer adoption. Data-only readers need no change.

## Failure semantics

Remote refusal and command exit are **results**, not thrown local connection errors.
`WireClientError` describes local failures: `invalid-request`, `closed`, `capacity`,
`cancelled`, `timeout`, `unavailable`, `permission`, `transport`, `http`, `unsupported`,
`version`, `invalid-response`, `limit`, `unexpected-eof`.

Its `delivery` is `not-sent` or `unknown`. **Unknown does not mean failed execution.**
Especially after an unreadable publication acknowledgement, never blindly republish.
No method retries, falls back to CLI/SSH or silently converts failure into empty data.
`metadata` contains internal diagnostic context; do not forward it to an end-user UI.
Unary failures include `metadata.timing`: UTC start, monotonic elapsed/header time,
configured deadline, phase and caller-abort state. These describe the local attempt,
not proof of broker acceptance or an instruction to retry.

Readers ignore additive object fields. A foreign version on versioned responses is a named
`version` error. Status carries the local door version; publication acknowledgement remains an
unversioned exact response. Malformed required fields fail explicitly, without replay.

The readers of `/status` (`status()`, `StatusResultSchema`) and `/health` (`readBrokerHealth`,
`BrokerHealthSchema`) and their parts (`AuditStatusSchema`, `LaneStatusSchema`, `FleetNodeStatusSchema`,
`FleetEditionStatusSchema`, `FleetConfigStateSchema`) also read an enumerated value they do not know
— written by an agent or broker of a newer release — as `unrecognized`. It is distinct from every
value a writer sends, `unknown` included, so an exhaustive `switch` over such a field has a case for
it, and a decision must treat it as unknown or failed, never as fine. These readers do not bound how
many nodes a list holds; the response body is bounded by bytes. Results of calls, streams,
publications and peer observations still refuse a value they do not know.

## Bounds and lifecycle

- Default RPC/stream duration 30s; explicit duration 1s–15min. Local total deadline allows
  10s for delivery of the remote terminal. Status uses the header/open timeout (default 10s).
- Publication deadline defaults to 30s and caps the whole response. Peer observation adds
  the native 2s observation bound to the open timeout.
- Data-only subscriptions have a header deadline. With `lifecycle: true`, `openTimeoutMs`
  bounds the first acknowledged broker lane, including time after HTTP headers. Once ready,
  quiet intervals have no inactivity deadline. Cancel explicitly.
- Default 32 active requests, configurable 1–256; excess requests fail without a hidden queue.
- Maximum JSON response 52 MiB (covers escaped bounded stdout/stderr); publication ack 16 KiB.
- Maximum NDJSON line 512 KiB, stream payload total up to 2 GiB (`1 GiB` broker default; `256 MiB`
  for protocol-1 peers). Limits can be reduced through `maxResponseBytes` and `maxFrameBytes`. The
  parser is pull-driven.

Typed item-framed streams use StitchKit's strict newline and terminal completion policy.
Packed stalled-reader gates verify bounded backpressure plateaus (`2/512` and `6/512` frames) and
multi-megabyte continuous subscriptions (600 frames across 26 MiB on one request without a lifetime
cutoff) on both Bun and Node. No `node:http` streaming fallback, implicit replay or inactivity
workaround exists.

The SDK version is independent from the agent/broker release, but each SDK declares one exact local
door revision. Raw HTTP consumers must implement that same current contract. Node 22.3.0+ and Bun
1.4.4+; ESM only, not a browser transport.
