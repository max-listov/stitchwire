---
title: Local candidate distribution and verification
description: Supported artifacts, isolated installation checks and the boundary before public publication.
type: architecture
status: active
created: 2026-08-30
updated: 2026-12-12 17:39 +04:00
---

## Artifacts

`dist/stitchwire` is JavaScript with a Bun shebang, not a native executable. Install Bun 1.4.4
or a separately verified compatible version first. Runtime requires Linux or macOS Unix sockets.
On macOS the runtime also needs StitchKit's native module, which reads a process's boot and start
identity for journal locks. The build writes it beside the artifact as
`dist/stitchwire.darwin-arm64.node` and `dist/stitchwire.darwin-x64.node`; install the one for the
machine's architecture at `../native/darwin-<arch>.node` relative to the binary (for
`~/.local/bin/stitchwire`, that is `~/.local/native/`). Without it a macOS lock records no process
identity and a reused PID cannot be told from the dead owner. Linux reads `/proc` and needs nothing.
The build finds both Darwin modules through StitchKit's build-only `stitchkit/files/packaging`
API, which StitchKit still marks as evolving: a change to its result is a build change here. One
plugin points the runtime, built as `bin/stitchwire`, at `native/darwin-<arch>.node`, and the
loader picks the module for the machine it runs on. The build must produce exactly one JavaScript
file. Packaging compares each module with the size and SHA256 that the StitchKit package published
when it was built, and returns the verified bytes; the build writes those bytes and does not read
the file again. A module substituted after installation fails the build with
`NATIVE_ASSET_DIGEST_MISMATCH`. The digest proves the module is the one that package shipped, not
that the package is the one we locked: that is answered by the lockfile. Installation writes the same `bin/` and `native/`
layout. If the module for the running architecture is missing, the runtime reports the backend as
unavailable even when the other architecture's module is present. Running on arm64 does not prove
the x64 module works.
`dist/client/stitchwire-client-<version>.tgz` is the optional ESM SDK, packed from the publishable
copy `dist/client-package/` that `bun run build:client` writes; its declared engine floor
is Node 22.3.0 / Bun 1.4.4. It declares `stitchkit` and `zod` as peer dependencies, so an install holds the
consumer's copy and no second one. The local receipt must name which versions were actually tested.
Contracts are bundled internally, not a third public package, and are also exposed through the
browser-safe `@stitchwire/client/contracts` subpath (depending only on `zod`, with zero `node:*`,
`process` or `Buffer` runtime dependencies). At both the peer floor and the development versions,
`bun run check:client-package` builds a consumer that re-exports the installed contracts. StitchKit
bundles it with the resolved peers and checks the exports in a browser VM. The separate checks
for the declaration graph, module composition and use without Node globals still apply.

Run `bun install --frozen-lockfile --ignore-scripts`, then `bun run verify`.
The same command is available through an optional manually dispatched hosted workflow, without
deployment or publication credentials. Release certification runs directly on owned runners.
A separate trusted workflow publishes new npm versions. Record the exact source and
artifact hashes, executed checks and actual platforms; do not relabel unexecuted hosted jobs green.
This runs
all package typechecks/tests, the runtime build, standalone artifact and packed SDK gates.
It also generates `dist/dependency-inventory.json` and `dist/THIRD_PARTY_NOTICES.txt` from installed
package metadata/notices reached through root/workspace dependency edges. Nested package versions
and installed optional peers are retained; unused Bun cache entries and dependency development
tools are excluded. Missing required dependencies fail the gate. This includes workspace build/test
tools and is not a minimal bundled SBOM or legal
approval. Missing upstream notice files are reported explicitly for review, never fabricated.
The standalone gate installs the artifact with its native module outside the source tree, starts two brokers
and two agents. CLI init, validation, doctor, activation dry-run and actual service success/refusal
are exercised with synthetic temporary configurations, and every journal lock the agents take must
record its owner's process identity. Packed SDK gates install into another
temporary project and exercise Node/Bun plus strict TypeScript, bounds and cleanup.
The enrollment gate runs the installed artifact's CLI through planning, admission, service proof,
independent owner attachment and detach. Its Linux `--systemd` acceptance additionally checks real
supervision, process ownership, access refusals and fresh-install crash recovery.

Candidate packing is not release publication. `scripts/create-candidate.ts --baseline
<approved-prior-artifact> --signing-key <key-file> --out <new-directory>` writes one candidate directory with two sealed sets,
each with its own `manifest.json` and `SHA256SUMS`:

| Set | Holds | Leaves the machine |
| --- | --- | --- |
| `release/` | runtime, native modules, runtime and SDK npm archives, `LICENSE`, `THIRD_PARTY_NOTICES.txt`, `dependency-inventory.json` | yes: it is the release |
| `rollback/` | the predecessor binary and its native modules, byte for byte | never |

The release manifest has the form every Stitch product release shares, `stitch-release/1`: `tool`,
`version`, `builtAt`, `requires` (each tool that must be on the machine first, at least at the stated
version; here Bun) and `assets`, where every file has a `name`, `platform`, `arch`, `kind`, `sha256`
and `bytes`. What only this product states (`client`, `flagDay`, `runtimeContract`, `privacy`) stands
beside those fields.

The rollback manifest names the release manifest's digest, so a rollback packet cannot be paired with
another candidate. Publication, smoke receipts, certification and SDK acceptance use one integrity
verifier, `verifyCandidate`. The operator must verify the predecessor against its trusted release
checksum before supplying it; executing `--version` alone is not artifact authentication. Existing
candidate directories are never overwritten. Rollback is byte-preserving and may contain historical
metadata unsuitable for public distribution, which is why it is a set of its own.

## Installation and removal

The gates a release passes, and what each one proves, are in the publication checklist's
[release decision](./publication.md#release-decision) — including the mixed-version smoke gate,
which needs the previous release's binary beside the candidate.

Install the runtime from npm
(`bun add -g stitchwire`, which ships `bin/stitchwire` beside `native/darwin-*.node` with zero external
runtime dependencies), or via the standalone installer (`contrib/install.sh`, generated from
`scripts/installer/` by `bun run build:installer` and verified for drift by `bun run check:installer`
during `bun run verify`). The installer wraps a zero-dependency bundled TypeScript program inside a
minimal Bash 3.2 shim that locates Bun (never installs it) and runs the bundle over stdin with the
single embedded `RELEASE_PUBLIC_KEY` trust root; it requires only `bash` and Bun, downloads
`manifest.json`, `SHA256SUMS`, `SHA256SUMS.sig`, `stitchwire-<version>`, and on macOS its architecture sidecar into `~/.local/bin` and
`~/.local/native`. The installer authenticates `SHA256SUMS.sig` with Ed25519 before using any checksum;
every release requires a valid signature with no unsigned fallback. The signed list covers the runtime,
native modules, and `manifest.json`. Mirrors serve identical signed bytes. Every new release also seals
`install.sh` into `manifest.json`, `SHA256SUMS`, and `SHA256SUMS.sig`, and may seal prebuilt signed
macOS launcher archives (`stitchwire-app-<version>.darwin-arm64.tar.gz` and
`stitchwire-app-<version>.darwin-x64.tar.gz`).

The same command installs and upgrades, and asks nothing. Its options:

| Option | Effect |
| --- | --- |
| `--version <X.Y.Z>` | exactly this release instead of the latest |
| `--from <folder>` | take the release files from a local folder: no request, the same signature, and every file the signed list names has to be there and match it |
| `--pubkey <spki-pem-file>` | verify `SHA256SUMS.sig` with an independently pinned key instead of the embedded one |
| `--json` | progress goes to stderr, one summary line to stdout |
| `--with-macos-app` | on macOS, install the signed `StitchWire.app` as well |
| `--no-install-bun` | accepted for callers that install several tools; Bun is never installed here |

The summary has `tool`, `action`, `fromVersion` and `toVersion`, and beside them `changed`, `path`,
`configured`, `restarted` and `warnings`. `action` is about the version: `installed` when no runtime
that states a release was there, `updated` when another one was, `noop` when it was this one. A repair
is a `noop` with `changed: true`.

| Exit code | Meaning |
| --- | --- |
| 0 | done |
| 1 | an error on this machine |
| 2 | refused by a rule: a downgrade, a second installation into the same prefix, a version above the node's brokers, an unsupported machine, a Bun older than the release requires |
| 3 | the release did not arrive, or its signature, checksums or manifest do not hold |

The last line on stderr is the reason, in words for a person and without a prefix: an application
shows it as it is. The installer reads `stitch-release/1` only; an older release installs with the
`install.sh` published beside it.

A node never runs ahead of its brokers, and the installer keeps that rule itself. On a configured
machine it asks the staged runtime for `status --brief --json` before replacing anything and refuses a
version above the oldest broker, or any upgrade while a broker does not state its release. On a
broker's own machine the person who runs the installer decides, because brokers are upgraded first.

After the files are replaced, the installer restarts the running systemd or launchd services whose
command executes the installed runtime, whatever the services are called, and waits until each runs the
new version and a node that was connected is connected again. This happens inside the replacement
transaction: a service that does not confirm puts back the previous files and is restarted on them. An
installer that runs inside such a service is refused, because the restart would kill it. A running
daemon that no supervisor owns is named in `warnings`.

`stitchwire status --brief --json` prints one line, needs no credential and exits 0 in every state:

- `tool`, `version` (the installed files) and `daemonVersion` (the running process, null when none);
- `configured` and `daemonState`: `running`, `stopped` or `unconfigured`;
- `update`: null, or `maxVersion` with a `reason`. It is the oldest broker's version, or the installed
  version when a broker is silent and on a broker's own machine, where an unattended updater must wait;
- `daemons` and `brokers`: what each configured half and each broker answered.

An application that installs StitchWire reads the product's description from
`@stitchwire/client/product`: `product` holds the id, label, repository, command and release public keys,
as data without imports. The release key is written only there; `scripts/build-installer.ts` embeds it
into the installer.

`--with-macos-app` needs `tar`, `codesign`, `plutil` and `ditto`. It downloads the app archive, checks
its checksum and `codesign`, and installs `StitchWire.app` atomically into `$STITCHWIRE_APP_DIR`
(default `~/Applications`). Set `STITCHWIRE_SKIP_LAUNCHSERVICES=1` to skip LaunchServices registration
when staging into temporary directories.

Release checksum trust root for consumer pinning:

- **Algorithm:** Ed25519 (`SHA256SUMS.sig` is a raw 64-byte signature over `SHA256SUMS`, or two
  in a row, 128 bytes, while the key is being replaced; a pinned key has to verify either one).
- **Key ID (first 16 hex chars of SHA-256 over SPKI DER):** `694f66be3063a492`
  (full SPKI DER SHA-256: `694f66be3063a4920cc76ccc04b6a2e67ab4456a2bd083f543e2e6da99da6294`).
- **SPKI PEM:**
  ```pem
  -----BEGIN PUBLIC KEY-----
  MCowBQYDK2VwAyEA0MFAOg326fFnUfZakiWAzOjZaTZn4iqby+r2mntzB2c=
  -----END PUBLIC KEY-----
  ```
- **Rotation policy:** a key rotation introduces the new public key in `packages/client/src/product.ts`
  (rebuilding `contrib/install.sh`) and this document before any release is signed with it; previously
  published releases remain signed under the key that sealed them, and consumers pinning `--pubkey`
  update their pinned PEM before accepting releases signed by the successor key.

Candidate `manifest.json` retains `flagDay: true` and
`runtimeContract: "exact release; operator acceptance is separate"` for manifest-schema continuity.
Brokers expose their exact running release as top-level `brokerVersion` on `/health` — in the whole
snapshot (`BrokerHealthSchema`) and in the withheld view any reader gets — and in
`stitchwire doctor --broker <url> --json`. The full `/health` snapshot also carries the broker's
supported wire protocol window (`protocol: { current, min }`), allowing rolling upgrades across
compatible protocol windows while still refusing incompatible protocols and verifying full release
convergence.

It downloads via native Bun `fetch()` over https only (a `STITCHWIRE_RELEASE_BASE` of plain `http:` is
accepted on strict loopback `localhost`, `[::1]`, or `127.0.0.0/8` alone), rejects credentials in base
or redirect URLs, rejects query strings or fragments in `STITCHWIRE_RELEASE_BASE`, and follows redirects
manually with an https-only policy, hop cap, byte ceilings, and request timeouts (supporting custom CAs
via `SSL_CERT_FILE`, `NODE_EXTRA_CA_CERTS`, and `CURL_CA_BUNDLE`). The runtime's file name is
`stitchwire-<version>`, and a manifest that does not list it is refused before a download. Before
downloading or swapping artifacts, the installer refuses any destination slot occupied by a directory,
symlink-to-directory, non-directory parent or non-regular file (such as a FIFO or socket) without
modifying its contents. Idempotency (`unchanged` / `changed: false`) requires each installed file to be
a regular non-symlink file matching both its SHA-256 digest and its exact mode (`0755` for
`bin/stitchwire`, `0644` for the macOS sidecar); wrong permissions or symlinks are replaced
(`changed: true`). Staged files are created exclusively with `O_CREAT | O_EXCL | O_NOFOLLOW`, explicit
descriptor permissions (`fchmodSync`, immune to restrictive `umask`), and `fsyncSync`; macOS `.app`
bundles are staged with `ditto` to preserve code signatures and bundle metadata in
`~/Library/Caches/com.stitchwire.app/install.noindex` on the same volume when installing into
`~/Applications` or `/Applications` (falling back beside the destination directory on other volumes
or custom directories), unregistering any replaced bundle before swap and displaced backup before
removal with best-effort recovery on rollback (unless `STITCHWIRE_SKIP_LAUNCHSERVICES=1`). The new runtime answers
`--version` from a staged copy beside its staged native module before any installed file is replaced,
and external subprocesses run asynchronously with bounded timeouts so `SIGINT`/`SIGTERM` interrupt
immediately. Before reporting `ready:`, the installer verifies every final installed file's regular-file
type, exact mode, effective read/execute permissions and SHA-256 digest — inside the replacement
transaction on updates so any verification failure triggers rollback rather than reporting ready. A run
stopped during replacement puts the previous files and macOS `.app` bundle back. If restoring any file
or `.app` fails, the installer keeps every backup needed for recovery, names the failed targets and
exact preserved backup paths on stderr without claiming restoration succeeded, and exits non-zero. The
installer is for one machine:
it is not how a fleet rolls back, which is the release's own coordinated procedure over the copies
each node kept. `bun run check:runtime-package` packs `dist/runtime-package/stitchwire-<version>.tgz`
and exercises it in an isolated install through the `node_modules/.bin/stitchwire` symlink, verifying
both runtime health and native lock identity on macOS.

Place private `broker.json` or `node.json` under the operator's `STITCHWIRE_CONFIG_DIR`; use
`STITCHWIRE_STATE_DIR` for writable state. Local owners declare services and topics in sibling
`services.d/` and `events.d/` drop-in directories beside `node.json` (only a configuration file named
`node.json` has them; `0700` dirs and `0600` `*.json` files owned by the agent's user and writable by
nobody else) rather than editing `0600 node.json` or restarting the agent. Do not reuse another
node's credentials. A broker and an agent can have distinct config/state directories. Run
`stitchwire broker` or `stitchwire agent` with those explicit environment values. The agent refuses a
plain `http:` or `ws:` broker URL outside loopback. Production TLS termination and service
supervision are operator responsibilities, not installed by package import.

The `contrib/systemd` examples are user units installed under `~/.config/systemd/user`; use
`systemctl --user`. Their `%h` refers to that user's home and no `User=` template expansion is needed.
Install Bun in `~/.bun` and the runtime in `~/.local/bin`, and create writable state before enabling.
Both systemd and launchd examples name Bun explicitly, because a service's minimal PATH may not find it.
The launchd example needs all `USERNAME` placeholders replaced before bootstrap.

On macOS, `com.stitchwire.agent.plist` launches through `StitchWire.app/Contents/MacOS/stitchwire-launcher`,
so macOS attributes local-network permissions to StitchWire instead of a bare interpreter. The bundle
is built from a source checkout:

- `bun scripts/macos-bundle.ts` compiles the launcher with `clang` (Xcode Command Line Tools) for
  macOS 13 and later, and installs `~/Applications/StitchWire.app`. Assembly, icon, signing,
  notarization and the atomic replacement are StitchKit's (`stitchkit/service-host/macos`); the
  launcher, the build fingerprint and the release archive are defined here.
- It signs only with the operator's own Developer ID Application identity; there is no ad-hoc
  fallback. `--identity <SHA-1>` names one; otherwise the keychain has to hold exactly one identity
  that fits, and several are refused by name. With an installed bundle only its own team fits: macOS
  ties the Local Network permission to the team, and a bundle of another one would ask again. Remove
  the installed bundle to change teams on purpose.
- Without such an identity, remove the launcher entry from `ProgramArguments` and launchd runs Bun
  directly; macOS then attributes the agent's network access to Bun.
- An installed bundle records a fingerprint of its launcher source, compiler flags, Info.plist and
  icon, not of the signer. `bun scripts/macos-bundle.ts` rebuilds when it differs and says why;
  `--force` rebuilds a current one.
- The launcher forwards every signal it can safely catch to its child — not SIGSEGV, SIGBUS, SIGILL,
  SIGFPE or SIGTRAP, which macOS cannot tell from a fault — and ends by the child's signal or exit
  status.
- Its only launch guard is that launchd is its parent: any launchd job of the same user can run a
  program under the bundle's identity, which is therefore trusted exactly as the user account.

The [service recipe](../../examples/service/README.md) explains grants. For SDK-free reads, POST a
JSON `ServiceCall` to `/wire/services/invoke` using HTTP over the configured local Unix socket; the
body contains `to`, `service`, `revision`, `operation`, JSON-string `payload`, and `timeoutMs`.
Parse the versioned result and its delivery outcome, not just HTTP 200. The standalone gate executes
this path without importing the SDK. Every door path is composed by the contract that declares the
endpoint — `packages/contracts/src` — and quoted here for readers who will not import it.

Before removal, stop the exact supervised process and revoke its broker admission/grants. Remove
only its installed artifact and service definition. Preserve token/config copies, audit data and
rollback until the operator's retention decision; uninstall never recursively removes a home or
shared state directory. To remove the optional client dependency, use `bun remove @stitchwire/client`
in the consumer project after its imports are gone. Wire does not deploy or migrate that consumer.

## Publication boundary

The [publication input contract](publication.md) defines the history-free product snapshot, which
artifacts may enter a reviewed release packet and what must be true before the repository opens.
Public releases never attach private rollback packets: release publication uploads only the
candidate's `release/` set, including the detached signature of its checksum manifest.

The publisher uploads the sealed assets to a GitHub Release draft. It checks the names and
versions inside both npm tarballs and dispatches the tagged workflow with the approved manifest digest.
A job with draft access transfers the candidate into an immutable Actions artifact. The publishing
job verifies its signature, tag, manifest digest and contents, then publishes with npm OIDC.
The operator checks the registry bytes, verifies signatures with `npm audit signatures`, and binds
each new archive to the workflow, tag and commit in its SLSA statement before opening the release.
A retry accepts a previously uploaded archive only when its bytes match the candidate.

`scripts/publication-guard.ts` keeps every source manifest `private: true` — the root and all four
workspaces — and checks that the two publishable manifests, `@stitchwire/client` and `stitchwire`,
are generated into `dist/` without it. It refuses `--publish`.

`scripts/content-audit.ts --inventory <external-json>` scans source, docs and candidate artifacts
against an operator-supplied deny inventory and returns locations and labels, never matched values.
It is a content audit, not secret detection, history clearance or a security review. The artifact
path and token-shape checks do not certify:

- branches, tags or commit metadata;
- LFS objects;
- release assets or logs.

No history rewrite, ref movement, registry publication or visibility change is part of local
verification.
