# Changelog

## 0.71.0 — 2026-12-31

Transfer large files over services, manage service namespaces in one command, inspect caller processes, and reach NAT-behind sshd via ProxyCommand.

### ⚠️ Breaking changes

**Who must act:** operators upgrading a fleet (upgrade every broker before upgrading agents), services importing `createServiceIngress`, `serviceCaller`, `createFileUploadReceiver`, `createFileStreamResponse` or `FileUploadRejection` from `@stitchwire/client`, projects that install `@stitchwire/client` with `stitchkit` 0.154.0, and tests that construct a `ServiceCaller` by hand.

- Upgrade every broker before upgrading any agent: a `0.70.0` broker admits protocol 1 only and rejects protocol-2 agent handshakes, while an upgraded broker continues serving `0.70.0` agents during rollout ([ADR 0015](docs/decisions/0015-narrow-ssh-byte-stream.md)).
- Import owner-side service ingress and file-reception helpers from `@stitchwire/client/server` instead of the root `@stitchwire/client` entry ([client guide](packages/client/README.md)).
  - Moves `createServiceIngress`, `serviceCaller`, `ServiceCaller`, `createFileUploadReceiver`, `createFileStreamResponse`, `FileUploadRejection`, `CommittedFileUpload`, and `FileStreamSource` to `@stitchwire/client/server` so the root entry loads only the client door transport without `stitchkit/server`.
- Add `process` (`CallerProcess | null`) to a `ServiceCaller` that a test of yours makes by hand: the type asks for it now.
- Install `stitchkit` 0.155.0 or later beside `@stitchwire/client` 0.42.0: the client imports entries that 0.154.0 does not have.
- Upgrade every broker and every node that reads the fleet bundle before publishing an edition with `ssh: true` or `directCertSha256`: `0.70.0` rejects the whole edition ([ADR 0015](docs/decisions/0015-narrow-ssh-byte-stream.md), [ADR 0016](docs/decisions/0016-direct-lan-peer-lane.md)).

### Added

- Connect two inner machines on the same local network directly over mutual-TLS `node:tls` peer lanes without crossing a remote broker ([ADR 0016](docs/decisions/0016-direct-lan-peer-lane.md)).
  - Opt-in per node (`direct.enabled: false` by default, zero port or overhead when disabled, forbidden for `outer` nodes): each opting-in node pins its permanent `createOwnCertificate()` DER SHA-256 digest in `members.<node>.directCertSha256` inside the signed fleet bundle, listens only on private RFC 1918 / ULA interfaces, dials only hinted addresses inside a local interface subnet with exponential backoff, and caches broker-relayed hints (`direct:announce` / `direct:peers`) in `direct-peers.json` (`0600`) for offline LAN operation.
  - Carries unary services, service streams and SSH over shared `ServiceExecutor`, `StreamProducerManager` and `SshTargetManager` instances using priority-queued `lane-codec` frames (keeping legacy `rpc:call`, `profile` streams and `events` broker-only), converges mutual dials to one socket without dropping work, syncs newer signed fleet bundles directly across peers, guards against silent TCP drops via a 250 ms pre-dispatch probe after 2 s of silence and an active-only watchdog, and records `transport: 'direct'` and `direct-*` events in node audit journals and `stitchwire status`.
- Find a direct peer on the local network without a broker, as DNS-SD `_stitchwire._tcp` ([configuration](docs/architecture/configuration.md)).
  - Works only with `direct.enabled`; `direct.discovery: 'off'` keeps the machine silent.
  - An answer is only a place to dial. The pinned certificate still decides who is there.
- Hold parts of a file until a sleeping machine takes them, with the separate program `stitchwire parcels --config <file>` ([ADR 0017](docs/decisions/0017-parcel-receiver-beside-the-broker.md)).
  - A machine books room and hears of each part through the service `stitchwire.parcels`; the sender uploads to signed HTTPS addresses.
  - Nothing listens until the program is started.
- Name a group of equal machines once in `roles` of a source manifest, with `forbidTargets` for the machines it must never call ([fleet bundle](docs/architecture/fleet-bundle.md)).
  - Signed editions stay as they were: the roles are expanded before signing.
- Follow the state of the local agent without polling with `client.followState()` ([client guide](packages/client/README.md)).
  - A complete snapshot comes on connection and after each real change; an idle machine sends nothing.
- Check before an upgrade which local services refuse the new request, with `stitchwire doctor --services` ([service diagnostics](docs/architecture/service-diagnostics.md)).
  - It calls no handler and works beside an older running agent.
- Reach a NAT-behind machine's own loopback `sshd` through `stitchwire ssh-proxy <node>` as an OpenSSH `ProxyCommand` over wire protocol version 2 ([ADR 0015](docs/decisions/0015-narrow-ssh-byte-stream.md), [product boundaries](docs/architecture/product.md)).
  - Closed by default with explicit dual opt-in: a named-pair `ssh: true` grant in the fleet manifest / broker `sshGrants` (no wildcards, no `outer` callers, no paired devices) plus local `ssh.enabled: true` and `ssh.allowCallers` on the target node (never overwritten by fleet bundles).
  - Target agents connect strictly to `127.0.0.1:<ssh.port>` with `TCP_NODELAY`, require an RFC 4253 `SSH-` server banner before forwarding any caller byte, bind all in-session frames to authenticated sockets without zstd compression, enforce dual credit windows and finite deadlines (24h lifetime, 1h idle, 4 per pair, 16 per target), revoke live and pending sessions immediately on grant removal, and audit open/close metadata (including kernel-verified `callerProcess` via `serveNode({ unix, onUpgrade })`) without contents.
- Transfer files above 1 MiB through `@stitchwire/client` with `createFileTransferClient`, `createFileStreamResponse`, `createFileUploadReceiver` and `fileTransferOperations` ([service request bounds](docs/architecture/service-request-bounds.md), [client guide](packages/client/README.md)).
  - Uploads use StitchKit `uploadInChunks` (4 concurrent parts by default, adapting downward to `maxInflight` on `capacity` `not-dispatched` refusals, with index-ordered whole-file SHA-256 verification) and `createChunkSpool` scoped per caller, retry lost part and finalize answers idempotently, sweep abandoned spools on a schedule and roll back failed commits without discarding the spool.
  - Downloads stream backpressured `SWFT` v1 frames with one-pass SHA-256 verification into `createManagedFileBoundary().write()`, rejecting corrupted, truncated, aborted or revoked transfers before publishing the file.
- Declare per-member fleet topics once in source manifests with `topicRules` (`FleetSourceManifestSchema`, `FleetTopicRuleSchema`, `expandFleetSourceManifest` in `@stitchwire/client/fleet`) ([fleet bundle](docs/architecture/fleet-bundle.md)).
  - Keeps `FleetManifestSchema` unchanged for signed editions (`0.70.0`-compatible, no `topicRules` in signed bundles): `stitchwire fleet sign`, `publish` and `namespace` expand `{node}` templates across matching members (with optional `zones` and reasoned `exclude` entries, rejecting collisions and `outer` cross-node subscribers) before signing while preserving `topicRules` in the source file.
- Manage a node's service namespaces in one command with `stitchwire fleet namespace <add|remove|list>` ([service declarations](docs/architecture/service-declarations.md)).
  - Validates all flags before writing to disk, rejects overlapping prefixes on the same node, updates the fleet manifest, signs and installs the next fleet edition and waits for live convergence without restarting unrelated services.
- Continue typed service streams across planned boundaries with `followServiceStream`, structured `plannedEnd`/`streamEndReason` markers, and silence/permanent-failure policies ([client guide](packages/client/README.md)).
  - Protocol-2 `stream:end` carries `planned: true` when a service stream hits its post-header `lifetimeMs` ceiling (stripped for protocol-1 peers), separating planned rotations from opening timeouts and `idleTimeoutMs` stalls; `createServiceFetch` preserves existing `detail` text while exposing `streamEndReason`, `plannedEnd`, and browser-safe `isPlannedStreamEnd` / `streamEndReasonOf`.
  - `followServiceStream(open, options)` calls `open(signal)` strictly after the caller consumes the last item, rotates without pause on `plannedEnd` or post-progress `limit` (refusing zero-item `limit`), delegates non-Wire errors to `onError` (stopping by default), and shares `silenceTimeoutMs` and `onPermanentFailure` (`wait | stop`) with `client.follow`.
- Classify StitchWire failures in one browser-safe helper `classifyWireFailure` exported from `@stitchwire/client` and `@stitchwire/client/contracts`, backed by exhaustive contract tables ([client guide](packages/client/README.md)).
  - Reports `delivery` (`not-dispatched | received | unknown`), `permanence`, `retry` (`safe | idempotent-only | do-not-retry`), `backpressure`, `side` and `retryAfterMs` uniformly across `WireServiceError`, `WireClientError`, `ServiceOutcome` (owner HTTP `429`/`5xx` as `received`, never `safe`; `501`/`505` as `permanent`), `call()`, `stream()` (protocol-2 `delivery` distinguishes open-time refusal from mid-stream revocation/abort), `subscribe()` and `publish()`; non-caller shutdown/disconnect cancellations classify as `transient` so idempotent callers retry across broker or agent restarts.
  - `extractWireServiceError`, `extractWireClientError`, `wireErrorCode` and `classifyWireFailure` match Wire errors structurally across duplicate or newer minor copies of `@stitchwire/client` instead of relying solely on `instanceof`, tolerating additive fields and classifying unknown future codes cautiously without ever marking them `safe`.
- Deliver kernel-verified caller process identity on `serviceCaller(context).process` across machines over wire protocol version 2 ([client composition](docs/architecture/client-composition.md), [product boundaries](docs/architecture/product.md)).
  - Carries `pid`, `uid`, `executable`, `name` and macOS `pidVersion`, read from the calling node's local Unix door via `serveNode` and `unixPeerOf`; cannot be forged through HTTP headers or JSON payload fields, and omitted for paired devices and protocol-1 peers.
- Report broker-observed ISO 3166-1 alpha-2 `country` (`string | null`) for each node in `PresenceSchema`, `status().nodes` and `/health` over wire protocol version 2 ([distribution](docs/architecture/distribution.md), [client guide](packages/client/README.md)).
  - Resolved offline once per broker admission from the peer IP via StitchKit `lookupServerCountry` (never performing DNS or network lookups and never exposing raw peer IPs), returning `null` for private, loopback or unknown addresses, preserving the last observed country while offline, merging across multiple brokers (`same` or `country + null` wins, conflicting countries yield `null`), and omitting the field for protocol-1 peers (`0.70.0`).
  - Bundles the compressed country database inside the compiled single-file program and in `geo-data/server-country.mmdb.gz` of the npm runtime package; only brokers load it, while agents never open the database.
- Provide the blocking Rust local-door crate `stitchwire-client` in `rust/` and document the `agent.sock` HTTP/NDJSON protocol ([local door](docs/architecture/local-door.md), [Rust client](rust/README.md)).
  - Implements `status` (parsed + raw JSON), `EventPublisher` (`bootId` + per-topic monotonic `seq`) with three post-send `publish` outcomes (`Accepted`, `Refused`, `DeliveryUnknown`) plus pre-send `NotSent` errors, reconnecting `follow` with `Missed` detection, unary and streaming service calls, drop-in declaration/descriptor writers, and a bounded-concurrency `ServiceIngressServer` (`0600` Unix socket, HTTP `503` above `maxInflight`, exact `createServiceIngress` 400 refusal details) with immediate `poll(2)` cross-thread cancellation and zero-panic Clippy lints (`panic = "abort"` safe).
  - Verifies TypeScript and Rust parity against one schema-generated corpus (`packages/contracts/fixtures/door-contract-examples.json`) and includes `bun run check:rust` in `bun run check`.
- Ship reusable service call helpers in `@stitchwire/client` and record `callerProgram` in broker service and stream audit journals ([client guide](packages/client/README.md), [service diagnostics](docs/architecture/service-diagnostics.md)).
  - Exports `createServiceCallQueue`, `withServiceCallQueue`, `createWireClientPool`, and `serviceBindingLimitsFromDescriptor`.
  - `createServiceCallQueue` / `withServiceCallQueue` queues calls up to each service's `maxInflight` and/or a global `maxConcurrent` cap, removes aborted waiters without dispatching (`cancelled`, `not-dispatched`), enforces optional `maxWaitMs` (`capacity`, `not-dispatched`), and isolates `onObserve` telemetry errors.
  - `createWireClientPool` shares one `WireClient` per Unix socket with lease-based idle eviction (`acquire`) and long-lived pinned access (`get`), evicting entries immediately if closed by a holder; `serviceBindingLimitsFromDescriptor` derives valid unary `limits` and `streamLimits` from any `ServiceDescriptor`.
  - Broker `service`, `service-batch` (grouped per `callerProgram`) and `stream-open` audit records carry kernel-observed `callerProgram` on protocol-2 calls and refusals without exposing full filesystem paths.

### Changed

- Apply compatible `node.json` and `broker.json` policy and descriptor updates in place without dropping connections, sockets, or unaffected SSH sessions, service streams and event subscriptions ([configuration](docs/architecture/configuration.md), [fleet bundle](docs/architecture/fleet-bundle.md)).
  - Uses StitchKit's `startConfigReloader` `update` hook with two-phase validation and synchronous table commit (falling back to full replacement on static field changes or mid-commit errors), re-checks policy across async open boundaries to close mid-open races, and hands live commands during full agent replacement to a process-owned `DetachedCommandDrainer` that drains before exit with zero orphaned children.
- Summarize high-frequency agent service and publication audit journals into bounded per-minute `service-summary` and `publication-summary` frames and cap `agent.log` in place ([service diagnostics](docs/architecture/service-diagnostics.md)).
  - Preserves exact call and publication counts (`serviceTraceCounts` / `publicationTraceCounts`), records bounded OS `callerProgram` names in summary keys, writes the first failure per key/minute, slow calls (`>= 1000 ms`), and sampled successes (`1/50` services, `1/100` publications) in full, bounds summary memory with a 256-key ceiling plus overflow row and fixed-memory `p50Ms`/`p90Ms`/`maxMs` histograms, and keeps `agent.log` under 8 MiB (retaining a 2 MiB whole-line tail at mode `0600`) via StitchKit `keepServiceLogShort`.
- Switch multi-broker `TargetLaneSelector` from EWMA to a 9-sample rolling lower median with a 3% / 1.5 ms tie band and 5% / 2.5 ms Schmitt-trigger hysteresis so 10% tail spikes no longer knock callers onto a slower cross-host broker while genuine degradation still switches within 5 calls.
- Carry protocol-2 `stream:chunk` payloads as raw bytes without base64 and coalesce small producer reads up to 32 KiB without timers ([service request bounds](docs/architecture/service-request-bounds.md)).
  - Avoids eager binary stringification in `@socket.io/bun-engine`.
  - Keeps protocol-1 (`base64`) compatibility in both directions for `0.70.0` peers and paired devices and leaves the local Unix door JSON format unchanged.
- Advance the wire protocol ceiling to version 2 and raise the default broker stream byte limit from 64 MiB to 1 GiB ([service request bounds](docs/architecture/service-request-bounds.md)).
  - Keeps the `N` / `N-1` rolling compatibility window with protocol version 1, raises the maximum broker stream byte limit to 2 GiB, and caps protocol-1 peers at 256 MiB in both `stream:open` and `stream:invoke`.
- Abort in-flight service streams immediately as `denied` on both broker and target agent when a grant, service declaration or device is revoked.
- Refuse a file above the stream limit before its first byte, and name the limit; `admission.maxStreamBytes` of a broker changes without dropping connections ([service request bounds](docs/architecture/service-request-bounds.md)).

### Fixed

- Hear new service and event declarations on Linux after their folder was removed and made again at once. The new folder can keep the inode number of the old one, and the agent went on watching the removed folder.
- Close the step of a command that is stopped right after it starts, instead of leaving it running in the step file.
- Stop agents with quiet open service streams in fractions of a second instead of stalling ~5 s on `LANE_ACK_TIMEOUT_MS` after lane disconnect, and log per-phase stop timings for both agents and brokers ([configuration](docs/architecture/configuration.md)).
  - Cancels stream producers synchronously before `ServiceExecutor.drain()` aborts owner HTTP bodies and settles in-flight lane stream and unsubscribe ACKs immediately when a broker lane disconnects.
- Keep calling services built with `@stitchwire/client` 0.41.0 and earlier, which refuse a request that names the calling process ([service diagnostics](docs/architecture/service-diagnostics.md)).
  - The agent repeats the refused request without `callerProcess` and remembers it until the service opens its socket again. The handler of such a service never saw the first request.
  - Another `invalid-request` answer of a service is written in the audit and shown by `status` and `doctor` with its reason.
- Accept a grant of an outer node to itself without a warning: its own agent serves such a call, so the broker neither keeps the grant nor reports it as refused ([service diagnostics](docs/architecture/service-diagnostics.md)).
- Deliver the bytes of a service stream that fit below `responseBytes` before reporting `limit` ([client composition](docs/architecture/client-composition.md)).
  - A busy machine could join two records into one read above the limit. The whole read was dropped, and `followServiceStream` stopped although the first record fitted.
- Finish an enrollment while the agent replaces itself because another owner or the fleet changed the same configuration ([enrollment](docs/architecture/enrollment.md)).
  - The proof call met the closed door of the agent and `apply` answered `proof-failed`, although the node was ready a moment later.
- Find the configuration that the installed service names when the default folder of a Linux machine is empty ([distribution](docs/architecture/distribution.md)).
  - `status`, `status --brief` and `doctor` no longer call a working machine unconfigured or its configuration a different one.
  - An installation there again refuses a version above the oldest broker.

## 0.70.0 — 2026-12-29

A phone or a tablet connects with a key of its own, paired by a QR code, and calls what the owners of services opened to it.

### ⚠️ Breaking changes

**Who must act:** applications depending on `@stitchwire/client`, and whoever opens a service to phones.

- Upgrade StitchKit to 0.154.0 or later together with `@stitchwire/client` 0.41.0: the main entry does not load with StitchKit 0.153.0.
- Update every broker and agent before a service declares `devices`: an earlier agent refuses the whole declaration, and with it the service ([devices](docs/architecture/devices.md)).
- Add `device` to a `ServiceCaller` and `devices` and `follow` to a `WireClient` that a test of yours makes by hand: the types ask for them now.

### Added

- Let a phone in with `stitchwire device invite`, which draws a QR code for one device and five minutes; `device list` and `device revoke` show the devices and put one out ([devices](docs/architecture/devices.md)).
  - An application does the same with `client.devices` of `@stitchwire/client`.
  - A device serves nothing and is told nothing of the fleet. It calls only the machines of its invitation, and there only what `devices` in the declaration of a service opens.
  - Revoking ends its connections at once and needs no restart.
- Connect an iPhone, an iPad or a Mac application with the Swift package inside `@stitchwire/client` ([Swift client](swift/README.md)).
- Tell a device from a node in the handler of a service: `serviceCaller(...).device`.
- Follow a topic across restarts and refusals with `client.follow({ topic })`, which says when it is ready and what was missed ([subscriptions](docs/architecture/subscription-lifecycle.md)).
- Call a service whose machines are updated at different times: `createServiceFetch` takes `revision: 'any'`, and `invokeService` may leave `revision` out ([client composition](docs/architecture/client-composition.md)).
  - The default stays the exact revision. Update every broker and agent on the way first: an earlier one leaves such a call unanswered until its timeout.
- Try a phone without one: `examples/device` runs a broker, a machine and a service on one computer ([example](examples/device/README.md)).

### Changed

- Publish `@stitchwire/client` 0.41.0 from the same sources ([client guide](packages/client/README.md)).
- Build with StitchKit 0.154.0.

### Fixed

- Answer `unavailable` when the owner of a service restarts in the middle of its answer. Before, the call ended as `invalid-response`, as if the owner had answered wrongly.

## 0.69.0 — 2026-12-28

Service streams keep unary calls unblocked on the same owner socket, and service ingress inherits the outer HTTP server request lifecycle.

### ⚠️ Breaking changes

**Who must act:** applications depending on `@stitchwire/client`.

- Upgrade StitchKit to 0.153.0 or later together with `@stitchwire/client` 0.40.0: `createServiceIngress` now inherits the outer request lifecycle via `inheritRequestLifecycle` from `stitchkit/server`.

### Changed

- Publish `@stitchwire/client` 0.40.0 from the same sources ([client guide](packages/client/README.md)).
- Build with StitchKit 0.153.0.

### Fixed

- Isolate unary and streaming per-socket concurrency ceilings and executor admissions in `ServiceExecutor` (with doubled pooled transport connection headroom) so long-lived service streams never starve unary RPCs on the same owner socket.
- Forward the optional runtime `server` handle and inherit outer request lifecycle in `createServiceIngress`, keeping silent service streams alive past Bun `idleTimeout` and allowing `server.shutdown()` to drain cleanly without forced termination.

## 0.68.0 — 2026-12-27

StitchWire is one program for each system with everything inside, and every process of it has a name of its own.

### ⚠️ Breaking changes

**Who must act:** whoever installs with `install.sh`, enrolls Linux nodes, recognises the processes by name or path, or depends on `@stitchwire/client`.

- Take `install.sh` from the release: `releases/latest/download/install.sh`. The copy in `contrib/` is gone, and so are the units in `contrib/systemd`; `stitchwire service install [agent|broker]` writes the service ([services](docs/architecture/distribution.md#services)).
- Look for `stitchwire-agent` and `stitchwire-broker` on Linux, and for `stitchwire-launcher` and `stitchwire-service` on macOS. No process of the service is `bun` any more.
- A program that trusts the agent by its path has to name the new one: `<unit>.programs/stitchwire-agent` beside the program on Linux, `~/.local/libexec/com.stitchwire.agent.programs/stitchwire-service` on macOS.
- Take the programs `stitchwire-linux-<arch>` and `stitchwire-darwin-<arch>.tar.gz` from a release. They replace the script `stitchwire-<version>`, its `.node` files and the archive of the macOS app. `manifest.json` has an empty `requires`, and no `runtimeContract` and `privacy`.
- Remove `bun` from `supervisor` in an enrollment request, and name the compiled program as its artifact ([enrollment](docs/architecture/enrollment.md)).
  - `@stitchwire/client/enrollment` no longer exports `MINIMUM_BUN_VERSION` and `supportsBun`, and a result no longer has the phase `supervisor-unit`.
- Upgrade StitchKit to 0.152.0 or later together with `@stitchwire/client`: its main entry does not load with an earlier one.
- Before the first update on Linux move a directive such as `CPUQuota` from the unit into a drop-in. A directive that the update could not write again is refused by its name ([Linux service](docs/architecture/distribution.md#linux-service)).
  - A drop-in stays in force. One that replaces `ExecStart` is refused.
- Keep the configuration of the macOS service in `~/.config/stitchwire/node.json`. With another `STITCHWIRE_CONFIG_DIR` `stitchwire service install` refuses and changes nothing.

### Security

- Start the agent on macOS only with the command written into its signed app. Before, a launchd job of any program of the account could run code of its own with the Local Network permission of StitchWire ([macOS service](docs/architecture/distribution.md#macos-service)).

### Added

- Connect the machines of one person with one call: `connectMachines` of `@stitchwire/client/connect` ([machines of one person](docs/architecture/connected-machines.md)).
  - Nobody needs a domain, a certificate or a file to carry. The call uses whatever way to the machines the application has, SSH for example.
  - It may be repeated, finishes what was interrupted, and adds a further machine to the same fleet. A machine of another fleet is named and not changed.
- Encrypt at the broker without a proxy: `tls` in `broker.json` and `brokers[].certificate` in `node.json` ([configuration](docs/architecture/configuration.md#broker-certificate)).
- Keep a broker as a service on macOS too, with `stitchwire service install broker`.
- Tell which configuration runs: `stitchwire status --json` has the digest of the loaded file as `config.sha256`, and `/health` on the broker's own machine as `configSha256`.
- Install on a machine without Bun: the program carries its own.
- Install on Linux arm64.
- Return to the version before with `sh ~/.local/share/stitchwire/program/install.sh --previous`, without a network.
  - It does not return to 0.67 or earlier while a service stands: those releases cannot take over its service. The installer then exits with 1 and changes nothing. [By hand](docs/architecture/distribution.md#installation-and-removal) they come back.
  - The first update on Linux keeps the earlier unit as `<unit>.before`.
- Read in `stitchwire status --brief --json` where a build came from (`build`), which brokers are configured (`servers`, without keys) and what is wrong (`problem`).
- Show StitchWire in StitchMux: an installation puts its command in the list of programs that StitchMux reads.
- Write what a command did to the file that `STITCHKIT_STEPS` names, two lines for each command. Without the variable nothing changes.
- Keep the agent and the broker as services on Linux with `stitchwire service install`, `status` and `uninstall`.
- Inspect, dry-run, change and reset operational node and broker settings with `stitchwire settings` (backed by `settings.json`, a change journal, read-back verification and automatic hot-reload).
- Store Linux machine service files under `/etc/stitchwire` and `/var/lib/stitchwire` (`programFolders` `kind: 'machine'`), with one-shot migration from the legacy root home layout via `stitchwire service migrate-folders`.

### Changed

- An update restarts the services by itself, the broker before the agent, and waits until each answers with the new version. A build that starts and stays silent is replaced by the version before.
- A service that its owner stopped is updated too, and stays stopped.
- Commands and streams that the agent runs on macOS have rights of their own. They no longer inherit the Local Network permission of the service, and a command that needs it asks under its own name.
- The program takes about 90 MB on disk, and starting a command takes about 60 ms longer.

### Removed

- Remove the option to install the macOS service from a separate app: `stitchwire service install --app`.
- Remove `stitchwire prune-rollbacks`. `install.sh` keeps the version before the current one and removes older ones after a week.

### Fixed

- Return to the service that stood before when an updated one does not answer.
- Keep an enrolled node recognisable after an update has written its unit anew.
- Rank a build such as `0.68.0+dev.1` as the release that it names. Before, a node could not be updated while its broker ran such a build.
- Enroll a node while its broker, or the program delivered to it, is a build such as `0.68.0+dev.1` of the requested release. Before, the answer was `version-mismatch`.
- Refuse enrollment at once, before anything is written, on a Linux machine without `ss` from `iproute2`. The answer is `supervisor-failed` with `SS_UNAVAILABLE`; before, it was `runtime-unavailable` after a wait of twenty seconds.
- Notice on Linux that a service has replaced its socket. The new file may take the inode number of the old one, and a node then kept the connections it had opened to the earlier process.

## 0.67.2 — 2026-12-25

The macOS service answers in time on a busy Mac: launchd no longer limits its processor use.

### Fixed

- Run the agent on macOS with the launchd process type `Interactive`. Under the default limits a busy Mac left the agent almost no processor time: local calls waited for seconds and brokers dropped the node ([macOS service](docs/architecture/distribution.md#macos-service)).
  - `install.sh` rewrites the job. After an upgrade from npm, run `stitchwire service install`.

## 0.67.1 — 2026-12-25

The installer no longer reports a macOS service it has just confirmed as unconfirmed.

### Fixed

- Stop warning that the version of the macOS service is not confirmed when `install.sh` changes only its app. The runtime had already waited for the service to answer ([macOS service](docs/architecture/distribution.md#macos-service)).

## 0.67.0 — 2026-12-25

On macOS the agent becomes a service with an app of its own that is not listed among the programs of the Mac.

### ⚠️ Breaking changes

**Who must act:** scripts that call `install.sh --with-macos-app`, set its app variables, download the app archives, or copy the launchd template.

- Drop `--with-macos-app`, `STITCHWIRE_APP_DIR` and `STITCHWIRE_SKIP_LAUNCHSERVICES`. The installer keeps the macOS service without being asked, and the option is refused as unknown.
- Take the app from `stitchwire-app-<version>.darwin.tar.gz`. One archive with `StitchWire Service.app` replaces the two per architecture.
- Use `stitchwire service install` instead of the launchd template and the launcher source in `contrib/launchd`, which are gone ([macOS service](docs/architecture/distribution.md#macos-service)).

### Added

- Run the agent as a macOS service with `stitchwire service install`, read it with `status` and remove it with `uninstall`.

### Changed

- Keep the app of the service in `~/.local/libexec`. An upgrade moves the service there, removes `~/Applications/StitchWire.app` once nothing runs from it, and restores the earlier service if the new one does not answer.
- Move a launchd job that runs the agent through `~/.bun/bin/bun` without an app into the service as well.
- Show the new envelope icon in Login Items. An app built from a source checkout has a DEV badge on it.
- Publish `@stitchwire/client` 0.38.2 from the same sources. Its exported names are those of 0.38.1 ([client guide](packages/client/README.md)).
- Build with StitchKit 0.151.0 and StitchDevKit 0.331.0.

## 0.66.1 — 2026-12-24

The signed macOS app declares macOS 13 as its minimum, and the app is built, signed and notarized by StitchKit.

### Changed

- Build, sign, replace and notarize `StitchWire.app` with StitchKit. Building it from source no longer needs `rsvg-convert` ([distribution](docs/architecture/distribution.md)).
- Publish `@stitchwire/client` 0.38.1 from the same sources. Its exported names are those of 0.38.0 ([client guide](packages/client/README.md)).
- Build with StitchKit 0.150.1 and StitchDevKit 0.329.0.

### Fixed

- Start the launcher of `StitchWire.app` on macOS 13 and newer. It used to require the macOS version of the machine that built the release.
- Name an Apple notarization refusal as the reason when a signed macOS app is built. The refusal used to surface only at the next step.

## 0.66.0 — 2026-12-23

One command installs and upgrades with a rollback of its own, and audit history takes about an eighth of the disk.

### ⚠️ Breaking changes

**Who must act:** scripts and applications that call `install.sh`, read the release `manifest.json`, or read rolled audit files directly.

- Choose a release with `install.sh --version X.Y.Z`. The `STITCHWIRE_VERSION` variable is refused with a message that names the option.
- Read `action`, `fromVersion` and `toVersion` from the `install.sh --json` summary. They replace `previousVersion` and `installedVersion`.
- Handle the installer's exit codes: `1` is an error on the machine, `2` a refusal by a rule, `3` a release that did not arrive or failed verification ([distribution](docs/architecture/distribution.md#installation-and-removal)).
- Read `manifest.json` as `stitch-release/1`: files are listed in `assets`. This installer reads only that form; install an older release with the `install.sh` published beside it.
- Read rolled audit generations as `<path>.<n>.gz`. The active file stays plain JSONL ([size on the disk](docs/architecture/service-diagnostics.md#size-on-the-disk)).

### Added

- Install from a local folder without a network with `install.sh --from <folder>`. The signature and every file the signed list names are verified.
- Ask `stitchwire status --brief --json` what is installed, whether it runs and the highest version it may be upgraded to. It needs no credential and exits 0 in every state.
- Import `product` from `@stitchwire/client/product` in client 0.38.0 to read the repository, command and release public keys as data ([client guide](packages/client/README.md)).
- See the disk use of a journal in `journal.totalBytes` and failed compressions in `journal.compressionFailures`. Doctor reports the latter as the warning `audit.compression`.

### Changed

- Restart the running services during an upgrade and wait until they reconnect on the new version. The installer puts the previous files back when a service does not confirm.
- Refuse a downgrade, a second installation into the same prefix, and a version above the node's brokers.
- Keep rolled audit generations compressed. The broker's default is now 32 MiB per file and 15 generations: the same 512 MiB of history in under 100 MiB. A config that states `auditRotate` keeps its own limits.
- Build with StitchKit 0.149.0 and StitchDevKit 0.325.0.

## 0.65.1 — 2026-12-12

Build StitchWire and verify its client against StitchKit 0.143.1.

### Changed

- Use StitchKit 0.143.1 across the runtime and client packages. Check the installed contracts from `@stitchwire/client` 0.37.1 in a browser bundle.

## 0.65.0 — 2026-12-12

Expose the event byte limit in the client SDK and report oversized publications in a single line.

### Added

- Import `MAX_EVENT_BYTES` alongside `SERVICE_MAX_RESPONSE_BYTES` from the browser-safe contracts entry of `@stitchwire/client` 0.37.0 ([client guide](packages/client/README.md)).

### Changed

- Build with StitchKit 0.143.0 and StitchDevKit 0.312.0. Check the installed contracts entry in a browser build with its declared peers.

### Fixed

- Stop reading oversized input in `stitchwire events publish` at the event byte limit. The command exits with code 1 and reports the limit on stderr without printing a stack trace.

## 0.64.2 — 2026-12-06

Isolates macOS installer tests from LaunchServices, cleans temporary bundle staging, and updates StitchKit and StitchDevKit dependencies.

### Added

- Add `STITCHWIRE_SKIP_LAUNCHSERVICES` (`0` or `1`, default `0`) to the standalone installer (`contrib/install.sh`) and `releaseUnits` metadata in root `package.json` for release-content publication.
  - Rejects non-`0`/`1` values fail-closed before network requests and preserves default LaunchServices registration for standard macOS installs (see [distribution architecture](docs/architecture/distribution.md)).

### Changed

- Update `stitchkit` to `0.139.0` across workspace packages and `stitchdevkit` to `0.306.3` in root `devDependencies`; `@stitchwire/client` remains at `0.36.0` with unchanged public contracts.

### Fixed

- Stop macOS installer tests and temporary `.app` staging from leaving dead `com.stitchwire.app` entries in LaunchServices.
  - Isolate `test/install-stand.ts` inside `*.noindex` with `STITCHWIRE_SKIP_LAUNCHSERVICES=1`, rename installer staging/backup directories to `StitchWire.app.{install,prev}.<hex>.noindex`, and add a self-contained `lsregister -dump Bundle` regression test.
  - Move `scripts/macos/archive.ts` staging into `stage.noindex`/`verify.noindex`/`notarize.noindex` and unregister temporary or displaced bundles via bounded best-effort `lsregister -u` before removal in `scripts/macos/archive.ts` and `scripts/macos/bundle-swap.ts`.

## 0.64.1 — 2026-12-05

Library publication primitive, StitchDevKit 0.303.2 and rolling N/N-1 release smoke.

- Adopted `stitchdevkit` `0.303.2` (root `devDependencies` only) and retired the repository's legacy GitHub/npm release wrapper scripts (`scripts/publish-release.ts`, `scripts/workflow-publication.ts`, `scripts/publish-upload-check.ts`, `scripts/published-sdk.ts`, `test/published-sdk-env.test.ts`, and the `publish:release` script) in favor of `stitchdevkit/release/library`.
- Switched `scripts/release-smoke.ts` to `MIXED_PROTOCOL_MODE = 'compatible'` against `0.64.0`, verifying bidirectional `N` / `N-1` wire protocol `v1` rolling-upgrade interoperability in release smoke. `@stitchwire/client` stays at `0.36.0` with unchanged public contracts.

## 0.64.0 — 2026-12-05

Protocol-version rolling upgrades, service-stream self-loopback and StitchDevKit 0.303.0.

- Decoupled wire handshake admission from release convergence to enable zero-downtime `N` / `N-1` rolling upgrades (ADR 0014, superseding ADR 0007):
  - Added browser-safe wire protocol contracts (`WIRE_PROTOCOL_VERSION = 1`, `MIN_SUPPORTED_WIRE_PROTOCOL_VERSION = 1`, `ProtocolWindowSchema`, `ProtocolWindowReaderSchema`, `BrokerWelcomeSchema`, `isProtocolVersionSupported`, `formatProtocolMismatchDetail`, `isProtocolMismatchDetail`) and optional `protocolVersion` on `HandshakeSchema`.
  - Broker admission now validates `protocolVersion` against the supported window `[min, current]`, sends point-to-point `broker:welcome` (`brokerVersion`, `protocolVersion`) before presence announcement, publishes `/health.protocol: { current, min }` and records audited `connect-refused` + `stranded` sightings for unversioned or out-of-window peers while preserving bad-token precedence.
  - Agents track observed broker releases via `ReleaseWelcomeTracker`, `stitchwire status` explicitly distinguishes all six release states (including `AHEAD` and `not comparable`), `stitchwire doctor` and `enrollment` remain strict on release convergence, and `scripts/release-smoke.ts` supports both `MIXED_PROTOCOL_MODE = 'refused'` (for pre-protocol predecessors) and two-way `MIXED_PROTOCOL_MODE = 'compatible'` rolling probes (`scripts/smoke/rolling-pair.ts`).
  - Published `@stitchwire/client` `0.36.0` with forward-compatible optional `protocol?: { current, min }` on `BrokerHealthSchema` (`ProtocolWindowReaderSchema`, stripping additive fields and accepting pre-protocol `/health` payloads).
- Added local self-loopback for `service-stream` (`LocalServiceStreamCoordinator`):
  - Serving nodes (`serves: true`) now route self-addressed `source.kind === 'service'` streams directly through local `StreamConsumer`, `ProducerSession` and `ServiceExecutor` without crossing a broker lane, while keeping `serves: false`, remote targets and `profile` streams on the broker path.
  - Shared `maxStreamConsumers` admission slots across local and broker lanes, unified `DEFAULT_STREAM_SLOW_CONSUMER_TIMEOUT_MS`, added post-`open()` cancellation guarding in `ProducerSession.runService()`, and ensured synchronous `drainLocal()` cancellation with `no-connected-lane` (`delivery: 'not-dispatched'`) for post-drain opens.
- Updated `stitchdevkit` (root `devDependencies` only) to `0.303.0` and migrated `scripts/workflow-publication.ts` from `gh run watch` to bounded REST polling via `watchWorkflowRun` and `parseWorkflowRunId` from `stitchdevkit/release/library`.

## 0.63.0 — 2026-12-05

Transport acceleration, StitchKit 0.138.0 keep-alive and parallel verification.

- Accelerated WAN and local transport throughput across streams, ordered events and multi-broker lanes:
  - Added stream pipelining with configurable `chunkSize` and `maxInflightChunks`, write coalescing and batched `stream:window` credit acknowledgements across producers, brokers and consumers.
  - Added windowed ordered event delivery with broker `byTopic` subscription indexing and configurable `eventDelivery` inflight bounds.
  - Added latency-aware broker lane selection using EWMA probe RTT with healthy-lane stickiness and immediate failover.
  - Raised service descriptor concurrency and stream bounds (`ServiceDescriptorSchema`, `ServiceStreamLimitsSchema`), cached parsed descriptors by file stat in `DescriptorStore`, batched agent audit writes and replaced linear broker grant/volume lookups with indexed maps and a direct lane codec.
  - Eliminated redundant wire JSON parsing and byte-by-byte base64 encoding across contracts, local client and runtime (`@stitchwire/client` `0.35.0`, preserving `peerDependencies.stitchkit: ">=0.127.0 <1"`).
- Adopted `stitchkit` `0.138.0` across the runtime and workspace packages:
  - Pooled agent-to-owner Unix socket calls over `stitchkit/local` HTTP/1.1 keep-alive connections (`UnixTransportPool` with `withOptions` and `rejectWorldAccessible: true`, preserving owner uid/gid checks and `UNIX_TARGET_REFUSED` denial).
  - Narrowed agent trace journal schemas (`ServiceTraceJournalEventSchema`, `PublicationTraceJournalEventSchema`) and ASCII `TopicNameSchema` to unlock `stitchkit` single-pass diagnostic journal validation.
- Added reproducible transport throughput benchmarks (`benchmark:throughput`, `scripts/bench-delay-relay.ts`) and fixed `benchmark:background` for async `FleetConfigReconciler`.
- Accelerated repository verification and release publication with adaptive sharded testing (`scripts/test-shards.ts`), parallel `typecheck`/`verify` waves (`scripts/run-typecheck.ts`, `scripts/verify.ts`), concurrent clean-build staging (`scripts/check-clean-build.ts`) and bounded parallel release-asset verification (`scripts/publish-upload-check.ts`).

## 0.62.0 — 2026-12-05

Fleet store contracts, outer admission addresses and private 0700 directories.

- Added the contract-only `@stitchwire/client/fleet` entry point in `@stitchwire/client` `0.34.0` (zero Node/Bun I/O, `zod` only), exporting canonical operator store schemas (`FLEET_STORE_FILES`, `FleetManifestSchema`, `FleetInventorySchema`, `FleetReplicaSchema`, `FleetTrustFileSchema`, `AdmissionMarkerSchema`, `FleetBundleSchema`) and consistency helpers (`hasEnrollingReplicas`, `fleetManifestMatchesBundle`, `sameAddresses`).
- Extended `FleetAdmissionRequestSchema` (`zone: 'outer'` only), `EnrollmentAdmissionRequestSchema` and broker `enroll apply`/`status` with optional literal IP `addresses`, so outer nodes receive credential IP bindings on initial broker admission and drift is detected on `status`.
- Hardened private directory creation (`0700` at birth) in `stitchwire fleet keygen`, atomic fleet config writes and state directory initialization.

## 0.61.2 — 2026-12-04

StitchKit 0.136.8.

- Updated `stitchkit` to `0.136.8` across the runtime and workspace packages. `@stitchwire/client` stays at `0.33.0` with unchanged public contracts.

## 0.61.1 — 2026-12-03

Kept full-bundle node enrollment and StitchKit 0.136.5.

- Node enrollment (`plan`, `apply`, `status`, `detach`) without external `material` now accepts a member's kept `copy: full` fleet bundle at `fleet.copy` when `manifest.members[nodeId].copy === 'full'`, without modifying `fleet.copy` and while preserving `own`-only enforcement for external `material`, broker admission, `copy: own` / `outer` nodes, and fresh node config creation (`material-required`).
- Replaced the local atomic owner-preserving file writer in `packages/runtime/src/config/private-file.ts` with `writeFileAtomicSync({ mode: 0o600, owner })` from `stitchkit/files` (`stitchkit` 0.136.5).
- Updated dependencies to latest across workspaces: `stitchkit` 0.136.5, `stitchdevkit` 0.298.1 (root `devDependencies` only) and `@biomejs/biome` 2.6.10. `@stitchwire/client` stays at 0.33.0 with unchanged public contracts.

## 0.61.0 — 2026-12-03

Inner and outer node zones, TypeScript standalone installer and reliability fixes.

- Every manifest member states its zone, `inner` or `outer`. An outer member keeps only its own slice, is never the source of an access line and subscribes only to topics it produces; a manifest or broker configuration that says otherwise is refused. See [node zones](docs/architecture/node-zones.md). Already-signed pre-zone bundles on disk remain readable for this cutover release without fabricating zones until a zoned edition is published.
- The broker enforces the zone from its roster (`nodes[].zone`, optional; an entry without it is served as inner and reported as `zone: null`). An outer node is told only its own `nodes:list` row and receives no presence; its command, service and stream calls, subscriptions to other nodes' topics and `fleet:publish` are refused with the reason named, and a serving node's `service:declare` grant to an outer caller is refused. A broker that keeps the signed edition writes each member's zone into its roster.
- Presence rows (`nodes:list`, broker `/health`) carry `zone`. The `@stitchwire/client` 0.33.0 reader takes an unknown zone as `unrecognized` and an absent field as `null`.
- Node credentials can be revoked and bound to a machine: `revokedTokenSha256s` in the broker configuration, the `revoke` operation of `stitchwire config update broker`, and `addresses` on a roster entry. A connection from the broker's own machine is attributed to the right-most `X-Forwarded-For` entry its proxy appended; refusals are journalled with the address.
- A fleet admission request names the machine's `zone`; the operator answers `zone-mismatch` when the machine's own label disagrees.
- Broker `/health` gives its whole snapshot — roster, topics, fleet machines, limits — only to a reader on the broker's own machine: a loopback peer whose request carries no `X-Forwarded-For`, `Forwarded` or `X-Real-IP`. Every other reader gets `{ ok, withheld: true, brokerVersion, fleet: { latest }, bundle: { serial } }`. A node's enrollment reads that view of every broker it will dial (`readBrokerLiveness` in `@stitchwire/client` 0.33.0).
- The whole snapshot elsewhere: an inner node asks over its lane (`broker:health`, refused to an outer node with the reason), an application through its agent (`POST /broker-health { lane }`, SDK `brokerHealth({ lane })`), and `stitchwire doctor --lane <id>` runs the broker checks through it. `readBrokerHealth` and `doctor --broker` refuse a withheld answer as `permission` / `observation.permission`, validated against `BrokerHealthWithheldReaderSchema` on both readers.
- `@stitchwire/client` 0.33.0 preserves service delivery certainty when `onTrace` throws or when an owner response exceeds the reply ceiling, instead of reporting the call as not dispatched.
- Event delivery honors resume cursors across lagging lanes, reports offline event queue acceptance accurately, and binds in-flight RPC and stream requests to their owning connection.
- Broker presence indexes active connections by node (`O(N + C)`), eliminating repeated full-roster scans on `/health` and connection updates.
- Rewrote the standalone installer into modular zero-dependency TypeScript (`scripts/installer/`) bundled into the thin Bash 3.2 `contrib/install.sh` shim (`bun run check:installer`), retained backups on failed rollback, verified installed runtime file type and mode, and removed the unsigned `0.58.0` exemption.
- Hardened enrollment and CLI: consistent owner-ledger write/read bounds, full owner-set comparison before `ready`, preserved existing file owner/group and `0600` mode across atomic config writes, revoked-credential recognition, mode verification on reused enrollment files, structured proof diagnostics, single-read CLI door path validation, node `defaultTimeoutMs` for CLI calls, strict `prune-rollbacks` and `stream` flag parsing, and direct diagnostic-journal proof of version refusal in release smoke.

## 0.60.1 — 2026-12-02

DevKit npm trusted publication and StitchKit 0.136.1.

- Migrated npm trusted publication, GitHub OIDC context guards and post-publish provenance verification in `scripts/npm-release.ts`, `scripts/workflow-publication.ts` and `scripts/publish-release.ts` to `stitchdevkit/release/npm`, removing the local `scripts/npm-provenance.ts` copy.
- Kept `stitchdevkit` restricted to root `devDependencies` with explicit publication-boundary checks (`scripts/publication-guard.ts`, `scripts/build-client.ts`) and runtime/workspace dependency-graph isolation (`scripts/dependency-graph.ts`).
- Updated `stitchkit` to 0.136.1 across the runtime and workspace packages. `@stitchwire/client` stays at 0.32.1 with unchanged public contracts.

## 0.60.0 — 2026-11-29

Canonical StitchWire.app macOS bundle and Stitch family casing.

- Renamed the macOS background launcher bundle from its previous single-capital name to `StitchWire.app` and its `Info.plist` fingerprint key to `StitchWireBuildFingerprint` across the bundle builder, archive packer, standalone installer (`contrib/install.sh`), LaunchAgent template (`contrib/launchd/com.stitchwire.agent.plist`), docs and tests, with no compatibility aliases.
- `scripts/macos-bundle.ts` and `contrib/install.sh --with-macos-app` normalize mismatched directory casing on case-insensitive APFS via two-step staging with rollback on verification failure and unregister the old-case bundle path from LaunchServices (`lsregister -u`). Local `macos-bundle.ts` installs also accept `--notarize-profile`.
- Standardized remaining Stitch family identifier and documentation casing across active source files. Republished `@stitchwire/client` as 0.32.1 with unchanged public contracts.

## 0.59.0 — 2026-11-29

Signed installer, notarized macOS launcher and broker version probe.

- Releases seal `install.sh` inside the signed `SHA256SUMS` manifest and ship signed, notarized `Stitchwire.app` archives for `darwin-arm64` and `darwin-x64`. The installer supports `--json`, `--pubkey`, `--with-macos-app` and fail-closed flag parsing.
- Broker `/health` exposes top-level `brokerVersion` (included in `@stitchwire/client` 0.32.0 contracts and tolerant readers) and `stitchwire doctor --broker` reports it at the top level alongside the `broker.version` check.
- LaunchAgent templates bind `AssociatedBundleIdentifiers` to `com.stitchwire.app`, `Stitchwire.app` carries the updated brand mark and `StitchWire` display name, and systemd units, docs and CLI output standardize on `StitchWire` / `StitchKit` / `StitchMux` casing.
- Updated `stitchkit` to 0.135.0.

## 0.58.1 — 2026-11-27

Signed standalone updates and trusted npm publication.

- The standalone installer verifies an Ed25519 signature covering the release manifest, runtime and native modules before installing or upgrading. The original public release remains installable by exact version and checksum.
- The runtime and SDK (0.31.1) are published from the smoke-tested archives by the tagged GitHub Actions workflow. Each new npm version carries provenance linking it to the release commit.

## 0.58.0 — 2026-11-27

First public release.

Stitchwire connects services on machines behind NAT through a trusted broker. Agents dial
outbound over TLS. Applications use a local Unix socket for typed calls, bounded streams
and events. Broker and agent grants control what each caller may do.

- Install the broker, agent and CLI from npm as `stitchwire`, or download the standalone
  runtime and its SHA-256 checksums from GitHub Releases. The runtime supports macOS and Linux.
- Install the ESM client as `@stitchwire/client` at version 0.31.0. It includes TypeScript
  declarations, a browser-safe contracts entry point and helpers for service calls and broker health.
- Broker and agent versions must match. The SDK checks the local door protocol independently.

See the [quick start](README.md) for installation and a working service example.
