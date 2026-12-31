---
title: Local candidate distribution and verification
description: Supported artifacts, isolated installation checks and the boundary before public publication.
type: architecture
status: active
created: 2026-08-30
updated: 2026-12-30 06:30 +04:00
---

## Artifacts

`dist/stitchwire` is JavaScript that Bun runs, not a native executable. Install Bun 1.4.4
or a separately verified compatible version first. Bun does not have to be on `PATH`: the first two
lines of the file are read by `sh`, which takes Bun from `PATH`, else `~/.bun/bin`, `/usr/local/bin`
or `/opt/homebrew/bin`, and hands the same file over to it. The command stays one file with one
checksum (`scripts/runtime-header.ts`). Runtime requires Linux or macOS Unix sockets.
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

Building a release is not publishing it. `bun scripts/release/assemble.ts --out <new-folder> --release`
puts everything into one flat folder: a program for each system, both npm archives, `LICENSE`,
`THIRD_PARTY_NOTICES.txt` with the license of every package the programs are really made of and of the Bun
inside them, and `dependency-inventory.json`. A package without a license text stops the build. The
programs for a Mac are built, signed and notarized on a Mac.
`devkit installable seal` then writes `install.sh`, `manifest.json`, `SHA256SUMS` and its signature beside
them, and `devkit installable verify` checks the sealed folder. What a release consists of is declared
once, in `scripts/release/product.ts`; StitchDevKit makes the installer, the manifest, the proof and the
publication from it.

A build of the working tree for machines of one's own takes `--build <metadata>` in place of `--release`.
The folder then holds the programs alone, and each calls itself `<version>+<metadata>`. Seal it with
`--partial` and a key of your own, and give the public half to `install.sh --from <folder> --pubkey <file>`.
Build metadata does not change the rank of a version, so such a build goes over the release that it names
and that release goes over the build.

| File | Holds |
| --- | --- |
| `stitchwire-darwin-<arm64\|x64>.tar.gz` | the signed program and the app of the [macOS service](#macos-service) |
| `stitchwire-linux-<arm64\|x64>` | the program |
| `install.sh` | the installer, with the public release key written into it |
| `stitchwire-<version>.tgz`, `stitchwire-client-<version>.tgz` | the npm archives of the runtime and the SDK |

The manifest has the form every Stitch product release shares, `stitch-release/1`: `tool`, `version`,
`builtAt`, `requires` (what must be on the machine first: nothing) and `assets`, where every file has a `name`, `platform`, `arch`, `kind`, `sha256` and `bytes`.
What only this product states, `client` and `flagDay`, stands beside those fields.

## Installation and removal

The gates a release passes, and what each one proves, are in the publication checklist's
[release decision](./publication.md#release-decision), including the mixed-version smoke gate, which
takes the program of the previous release beside the new one.

There are two ways to install the runtime:

- From npm with `bun add -g stitchwire`: one script that Bun runs, `bin/stitchwire`, beside
  `native/darwin-*.node` and `geo-data/server-country.mmdb.gz`, without external runtime dependencies.
- From GitHub Releases with `install.sh`: one compiled program with its Bun and compressed offline
  country database inside (loaded only by brokers; agents never open it). Nothing has to be on
  the machine but `sh`, `curl` and `openssl`; on macOS its own Perl checks the signature.

```bash
curl -fsSL https://github.com/max-listov/stitchwire/releases/latest/download/install.sh | sh
```

`install.sh` puts the command at `~/.local/bin/stitchwire` and keeps what it needs in
`~/.local/share/stitchwire/program`. The same command installs and upgrades, and asks nothing. Its options:

| Option | Effect |
| --- | --- |
| `--version <X.Y.Z>` | exactly this release instead of the latest; an older one than the installed is refused |
| `--from <folder>` | take the release from a local folder: no request, the same checks |
| `--pubkey <file>` | check the signature with this Ed25519 key (PEM) instead of the one written into the script |
| `--previous` | return to the version before this one, without a network; once more goes forward again |
| `--json` | one line of JSON as the last line; everything else goes to stderr |
| `--no-install-bun` | accepted for callers that install several tools |

`sh ~/.local/share/stitchwire/program/install.sh --previous` is the way back on a machine: a copy of the
script stays there for it. A release up to 0.67 does not come back this way while a service stands, because
it cannot take over the service of a later one: the installer keeps the newer version, restarts nothing and
exits with 1. By hand it comes back like this:

- **macOS:** `stitchwire service uninstall`, then `rm ~/.local/bin/stitchwire`, then the `install.sh` of
  that release with `--version`. The configuration stays.
- **Linux:** the first update leaves the earlier unit beside the new one as `<unit>.before`, readable only
  by its owner. Put the earlier program and that unit back and restart the service:

  ```bash
  cp -p ~/.local/share/stitchwire/program/previous ~/.local/bin/stitchwire.return
  mv ~/.local/bin/stitchwire.return ~/.local/bin/stitchwire
  mv /etc/systemd/system/<unit>.before /etc/systemd/system/<unit>
  systemctl daemon-reload && systemctl restart <unit>
  ```

  A service of a user has its unit in `~/.config/systemd/user` and is restarted with `systemctl --user`.

| Exit code | Meaning |
| --- | --- |
| 0 | done |
| 1 | an error on this machine |
| 2 | refused by a rule, such as a downgrade or an unsupported machine |
| 3 | the release did not arrive, or its signature or checksums do not hold |

The last line on stderr is the reason, in words for a person: an application shows it as it is.

The installer authenticates `SHA256SUMS` with Ed25519 before it uses any checksum; there is no unsigned
fallback. The new program answers `--version` before it replaces the installed one. After the replacement
the installer runs `stitchwire service settle`, and when that fails the previous version is put back and
settled in its turn.

`stitchwire service settle` brings the services of this installation to the version of the command:

- Every [service](#services) that is wanted and runs another version is restarted, the broker before the
  agent, and each has to answer on its own door or port with the new version within 60 seconds. A process
  that only started is not enough.
- A node never runs ahead of its brokers. Before the first restart it asks them, and refuses a version
  above the oldest one, or any change while a broker does not state its release. On a broker's own machine
  the person who runs the installer decides, because brokers are upgraded first.
- A service that its owner stopped is brought to this version too and stays stopped. The next start runs it.
- It refuses to run inside a service it has to restart, because the restart would end it halfway.
- With nothing to do it changes and restarts nothing, and asks no broker.

`stitchwire status --brief --json` prints one line, needs no credential and exits 0 in every state:

- `tool`, `version` (the installed files) and `daemonVersion` (the running process, null when none);
- `configured` and `daemonState`: `running`, `stopped` or `unconfigured`;
- `update`: null, or `maxVersion` with a `reason`. It is the oldest broker's version, or the installed
  version when a broker is silent and on a broker's own machine, where an unattended updater must wait;
- `daemons` and `brokers`: what each configured half and each broker answered;
- `build`: `kind` is `release` for a signed release and `development` for a build of a working tree;
- `servers`: the brokers this node is configured for, each with its address and whether a key is kept. The
  key itself is never printed;
- `problem`: one sentence when nothing is configured or a configuration cannot be read, absent otherwise.

A command that is given no folder takes the default one. On a Linux machine whose default folder has
neither `node.json` nor `broker.json`, it takes the folder that the installed `stitchwire-agent` or
`stitchwire-broker` unit names with `--config`, and the state folder of that unit. `STITCHWIRE_CONFIG_DIR`
and `STITCHWIRE_STATE_DIR` win over both.

An installation puts itself in the list of programs that StitchMux reads, as
`~/.config/stitchmux/programs/stitchwire.json` with the path of the command, and leaves it with the last
service. Without StitchMux on the machine nothing is written. A list that cannot be changed is named on
stderr and does not fail the installation.

An application that installs StitchWire reads the product's description from
`@stitchwire/client/product`: `product` holds the id, label, repository, command and release public keys,
as data without imports. The release key is written only there, and `install.sh` gets it from there.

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
- **Rotation policy:** a new public key enters `packages/client/src/product.ts` and this document before
  any release is signed with it. Published releases remain signed under the key that sealed them, and
  consumers that pin `--pubkey` update their PEM before they accept releases signed by the successor.

`flagDay: true` in the manifest says that a rollback restores every machine or none. Brokers expose their
exact running release as top-level `brokerVersion` on `/health` — in the whole
snapshot (`BrokerHealthSchema`) and in the withheld view any reader gets — and in
`stitchwire doctor --broker <url> --json`. The full `/health` snapshot also carries the broker's
supported wire protocol window (`protocol: { current, min }`), allowing rolling upgrades across
compatible protocol windows while still refusing incompatible protocols and verifying full release
convergence.

The installer is for one machine: it is not how a fleet rolls back, which is the release's own
coordinated procedure. `bun run check:runtime-package` packs `dist/runtime-package/stitchwire-<version>.tgz`
and exercises it in an isolated install through the `node_modules/.bin/stitchwire` symlink, verifying
both runtime health and native lock identity on macOS.

Place private `broker.json` or `node.json` under the operator's `STITCHWIRE_CONFIG_DIR`; use
`STITCHWIRE_STATE_DIR` for writable state. Local owners declare services and topics in sibling
`services.d/` and `events.d/` drop-in directories beside `node.json` (only a configuration file named
`node.json` has them; `0700` dirs and `0600` `*.json` files owned by the agent's user and writable by
nobody else) rather than editing `0600 node.json` or restarting the agent. Do not reuse another
node's credentials. A broker and an agent can have distinct config/state directories. Run
`stitchwire broker` or `stitchwire agent` with those explicit environment values. The agent refuses a
plain `http:` or `ws:` broker URL outside loopback. TLS ends at the operator's proxy, or at the broker
itself with a certificate of its own ([configuration](configuration.md#broker-certificate)).

### Services

`stitchwire service` keeps the agent and the broker of a machine as services of its own system, `systemd`
on Linux and `launchd` on macOS.

| Command | Effect |
| --- | --- |
| `stitchwire service install [agent\|broker]` | install, update or move the service, and wait until it answers with this release; repeated, it changes nothing |
| `stitchwire service status` | the services of this installation, and what stands in the way, if anything |
| `stitchwire service settle` | for an installer: bring the running services to this version |
| `stitchwire service uninstall [agent\|broker]` | remove the service; configuration, state and the command stay |

These commands need the program that `install.sh` installs. The command from npm is a script that Bun runs,
so there is no file a service could start under a name of its own, and it refuses.

A service that does not answer with this release puts back the one that stood before. Each process has a
name of its own in `ps` and in a process monitor: `stitchwire-agent` and `stitchwire-broker` on Linux,
`stitchwire-service` and `stitchwire-broker` on macOS.

### Linux service

The unit is written whole, by one renderer, for `systemctl` of the system or of the user. The name of the
process is a second name of the same program file, in `<unit>.programs` beside the program.

- A unit written by hand is recognised by the program it runs, whatever the unit is called. An update
  keeps what its owner decided: user and group, working directory, environment, umask, limits, priority and
  the protection of the file system with the paths it leaves writable.
- A directive that the renderer cannot write again is refused by its name and nothing changes: dropping
  one, a limit for example, would quietly change what the service may do.
- A drop-in for the unit stays as it is and in force. Only one that replaces the command is refused, like a
  mask and a unit of this name from another directory. The folders of the configuration and of the state
  belong in the unit itself: an update asks the service where the unit says it is.

### macOS service

On macOS the agent runs as the launchd job `com.stitchwire.agent`. Two processes carry it, and both have
the name of the product in Activity Monitor and `ps`:

- `stitchwire-launcher` is the program of a small signed app, `~/.local/libexec/StitchWire Service.app`.
  By it macOS shows StitchWire with a name and an icon in Login Items and keeps its local-network access.
  Nobody opens the app, and there it is not listed among the programs of the Mac.
- `stitchwire-service` is the agent: the program of the release, copied to
  `~/.local/libexec/com.stitchwire.agent.programs`.

- An agent started by the `~/Applications/StitchWire.app` of an earlier release is moved, and so is one
  that launchd runs through the Bun of its authors in `~/.bun/bin`, without an app. When the moved
  or updated service does not answer, the earlier one is put back. The earlier app is removed once no other
  launchd job of the account runs from it.
- Without `node.json` there is no service; run `stitchwire service install` once the node is configured.
- A job that runs another installation or a program of its own is left alone and named in the refusal,
  and so is an agent that runs outside launchd.
- Any program of the account can write a launchd job for the launcher, so what it starts is written into
  its signed file: `agent --config <home>/.config/stitchwire/node.json`, with the program that its own
  team signed as the agent. Anything else ends with code 77. The home directory and `PATH` are those the system gives, whatever the
  job says, and besides the usual variables of a session only `STITCHWIRE_BUN` and
  `STITCHWIRE_STATE_DIR` pass.
- The service therefore reads that one configuration file. With `STITCHWIRE_CONFIG_DIR` naming another
  directory `stitchwire service install` refuses and changes nothing.
- The program is signed under an identifier of its own, so started without the launcher it has none of the
  rights of the app.
- The commands and streams the agent runs for its callers answer for themselves to macOS: they do not
  inherit the local-network access of the service, and one that needs it asks under its own name. Each
  gets exactly the environment of its profile. A profile that inherits a variable gets it only when the
  launcher passes that variable on.
- A program that recognises the agent by the path in its command line sees the path of
  `stitchwire-service` here, and `<unit>.programs/stitchwire-agent` beside the program on Linux.
- A command that is a Bun script finds the Bun of the machine that the service was installed with, first in
  its `PATH`: the program carries its own Bun for itself alone.
- The job has the launchd process type `Interactive`: under the default limits a busy Mac leaves the
  agent almost no processor time, so calls wait and the brokers drop the node.
- The job runs with `umask` `077`: what the agent and the commands it runs for callers write is readable
  by this account only, unless they set a mode themselves.

`bun scripts/release/assemble.ts --out <new-folder> --system darwin-arm64` builds the app and the program
from a source checkout. Only a notarized app has the plain icon; any other build carries the DEV one. It
signs only with a Developer ID Application identity of your own: `--identity <SHA-1>` names one, otherwise
the keychain has to hold exactly one. The launcher, signing and the move of a service are StitchKit's
(`stitchkit/service-host/macos`).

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
Release publication uploads the sealed folder as it is, with the detached signature of its checksums.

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
