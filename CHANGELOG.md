# Changelog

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
