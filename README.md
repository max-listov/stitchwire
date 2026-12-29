<p align="center">
  <img src="docs/assets/stitchwire-mark.png" width="180" alt="StitchWire" />
</p>

<h1 align="center">StitchWire</h1>

<p align="center">
  <strong>Broker-mediated typed RPC, bounded streams and volatile events between machines behind NAT.</strong><br/>
  No inbound node ports. No reverse SSH keys. No remote shell.
</p>

<p align="center">
  <a href="./LICENSE"><img src="https://img.shields.io/badge/license-MIT-2563eb" alt="MIT license" /></a>
  <img src="https://img.shields.io/badge/runtime-Bun%20%E2%89%A51.4.4-fbf0df?logo=bun&logoColor=000" alt="Bun >= 1.4.4" />
  <img src="https://img.shields.io/badge/client-Node%20%E2%89%A522.3.0%20%7C%20Bun%20%E2%89%A51.4.4-339933" alt="Node >= 22.3.0 | Bun >= 1.4.4" />
</p>

<p align="center">
  <img src="docs/assets/infographic-hero.jpg" alt="StitchWire: Node A behind NAT connects outbound over TLS through a trusted broker to Node B behind NAT" width="100%" />
</p>

<p align="center">
  <em>Agents need no inbound network ports. Each agent dials a trusted broker, which accepts the connection. Network connections require TLS. Plain HTTP is allowed on loopback. Local applications talk to the agent over a private <code>0600</code> Unix socket — directly over HTTP-over-Unix or through <code>@stitchwire/client</code>.</em>
</p>

```text
application → local Unix door → agent → trusted broker → agent → declared service
```

---

## Why

- **No inbound node ports.** Laptops, home servers and private VMs dial outbound over TLS to trusted brokers — no firewall holes, no reverse SSH tunnels, no remote shell. The agent refuses a plain `http:`/`ws:` broker URL anywhere but loopback, which is for local development.
- **Default-deny grants.** Operator-owned policy decides which caller can reach which target and operation. Service descriptors never grant access by themselves.
- **Honest delivery certainty.** Timeouts and cancellations report `unknown` delivery instead of silently replaying writes or masking missed events.
- **Private local `0600` door.** Applications talk to one local agent over a Unix domain socket and never manage daemons, keys or broker connections.

### The problem it solves

Connecting private machines usually turns into a tangle of reverse SSH tunnels, open firewall ports and fragile ad-hoc scripts. StitchWire replaces that mesh with one outbound-only brokered transport for typed RPC, pull-driven bounded streams and volatile pub/sub events — while services keep full ownership of their schemas, data, durable journals and business rules.

<p align="center">
  <img src="docs/assets/infographic-compare.jpg" alt="Without StitchWire: reverse SSH, open ports and ad-hoc scripts. With StitchWire: typed RPC, bounded streams and events over one clean wire." width="100%" />
</p>

## Install

### Runtime (broker, agent & CLI — Linux and macOS)

Install the runtime from npm with Bun. The package includes the native lock-identity modules for macOS.

```bash
bun add -g stitchwire
# or run without installing:
bunx stitchwire --version
```

Or install the program from GitHub Releases. It is one file with everything inside, so nothing has to be on the machine first, not even Bun. The installer needs `sh`, `curl` and `openssl`, checks the Ed25519 signature of the release against the key written into it, and starts the new program once before it replaces the installed one.

```bash
curl -fsSL https://github.com/max-listov/stitchwire/releases/latest/download/install.sh | sh
```

Then make the agent, or the broker, a service of this machine: `stitchwire service install [agent|broker]`.

The same command upgrades. It restarts the services that run the program, keeps a node at or below the version of its brokers, and when a service does not answer with the new version, the previous one is put back and runs. `sh ~/.local/share/stitchwire/program/install.sh --previous` returns to it later. `stitchwire status --brief --json` says what is installed, whether it runs and how far it may be upgraded. Options: [distribution](docs/architecture/distribution.md#installation-and-removal).

> **Platform note:** StitchWire runtime supports **Linux** and **macOS** (Unix domain sockets `0600` + `systemd` / `launchd`). Windows runtime and browser transport are not supported.

### Typed client SDK (Node ≥22.3.0 or Bun ≥1.4.4)

Install the SDK together with its required peer dependencies (`stitchkit` and `zod`) in your application with Bun or npm (see [`packages/client/package.json`](packages/client/package.json) for the supported peer ranges).

```bash
bun add @stitchwire/client stitchkit zod
# or
npm install @stitchwire/client stitchkit zod
```

`@stitchwire/client` declares `stitchkit` and `zod` as peer dependencies so your application keeps one copy of both. Importing the client does not start an agent: it talks to the one already running on the machine.

## Quickstart

Try the full isolated two-broker, two-agent typed service example locally (no external setup or fleet required):

```bash
git clone https://github.com/max-listov/stitchwire.git
cd stitchwire
bun install --frozen-lockfile --ignore-scripts
bun run example:service
```

Call a declared service from your application:

```ts
import { createWireClient, defaultWireSocketPath } from '@stitchwire/client';

// ~/.local/state/stitchwire/agent.sock unless STITCHWIRE_AGENT_SOCKET or STITCHWIRE_STATE_DIR is set.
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

## Four transport planes

| Plane | Purpose | Key invariants |
| --- | --- | --- |
| **Declared services** | Typed HTTP-over-Unix RPC & contract streams projected from [StitchKit](https://github.com/max-listov/stitchkit) contracts | Default-deny per caller/target/operation; opaque owner payloads; explicit byte & timeout ceilings |
| **Fixed command profiles** | Constrained execution of operator-declared binaries | Fixed executable path and argv rules; never a caller-selected shell |
| **Bounded streams** | Live stdout/NDJSON/framed feeds across nodes | Pull-driven credit backpressure, explicit terminal reason, cooperative cancellation |
| **Volatile events** | Pub/sub fan-out with sequence continuity checks | Bounded in-memory retention, explicit gap & boot-change frames — never silent data loss |

Runnable examples: [service](examples/service/README.md) · [stream](examples/stream/README.md) · [events](examples/events/README.md) · [phone](examples/device/README.md).

## StitchKit × StitchWire

<p align="center">
  <img src="docs/assets/infographic-ecosystem.jpg" alt="StitchKit and StitchWire: define contracts once and route them across every machine" width="100%" />
</p>

<p align="center">
  <em>Define a service contract once with <a href="https://github.com/max-listov/stitchkit">StitchKit</a> — route it across every machine over StitchWire.</em>
</p>

- **One contract, zero glue.** `serviceDescriptorFromContract()` derives operation IDs, exact static paths and stream framing directly from your StitchKit contract.
- **Owner ingress & caller fetch.** Mount `createServiceIngress()` on a `0600` Unix socket on the owner machine and hand `createServiceFetch()` to your existing typed StitchKit client on the caller — preserving cancellation, byte ceilings and `serviceCaller()` identity end to end.
- **Framework-optional.** Direct HTTP-over-Unix access to the `0600` local door requires no SDK and no StitchKit — any HTTP client over Unix sockets works. `@stitchwire/client/contracts` is browser-safe and requires only `zod` (no StitchKit, no Node built-ins). The `@stitchwire/client` transport SDK declares `stitchkit` and `zod` as peer dependencies (`stitchkit/transport` powers its Unix door client), while still supporting raw `invokeService`, fixed command profiles, bounded streams and volatile events without writing StitchKit service contracts.
- **Stitch family.** Pair [StitchKit](https://github.com/max-listov/stitchkit) contracts and StitchWire transport with [StitchMux](https://github.com/max-listov/stitchmux) for agent supervision and [StitchDevKit](https://github.com/max-listov/stitchdevkit) for typed project gates, task discipline and signed releases.

## Products and distribution

| Artifact | Source | Distribution |
| --- | --- | --- |
| Broker, agent & CLI runtime | `packages/runtime/src` | one program for each system on GitHub Releases, with `install.sh`; and `stitchwire` on npm (`bun add -g stitchwire`), which needs Bun ≥1.4.4 |
| Typed local client SDK | `packages/client/src` | GitHub Releases, and `@stitchwire/client` on npm (ESM + TypeScript declarations; Node ≥22.3.0 / Bun ≥1.4.4; peer `stitchkit` and `zod`) |
| Swift client for iPhone and Mac | `swift` | Inside `@stitchwire/client` on npm, as a local Swift package |
| Shared transport contracts | `packages/contracts/src` | Internal workspace package (`private: true`), bundled into runtime and client |

`stitchwire service install [agent|broker]` writes the service itself, under `systemd` on Linux and `launchd` on macOS ([services](docs/architecture/distribution.md#services)).

- **Broker TLS reverse proxy:** `contrib/nginx/stitchwire-broker.conf`

## Guarantees and deliberate limits

| Guarantee / Limit | Contract |
| --- | --- |
| **Trusted broker, no E2EE** | Brokers authenticate machine tokens by SHA-256 digest and can observe routed payloads |
| **Default-deny grants** | Service bindings and caller/target/operation grants are operator-owned; descriptors never grant access by themselves |
| **TLS on every network hop** | The agent refuses plain `http:`/`ws:` broker URLs outside loopback; loopback is for local development or a trusted local reverse proxy |
| **Honest delivery certainty** | Timeouts and cancellation can mean **unknown delivery** — never automatically replay uncertain writes |
| **Bounded streams** | Streams have explicit byte and time limits and a terminal reason; a quiet stream is not a dead one |
| **No durable broker queue** | Event retention is bounded and volatile; gaps are delivered explicitly so owners reconcile from their own durable state |
| **One fleet, one runtime version** | Brokers and agents enforce exact runtime version handshakes; mixed-version rolling upgrades are refused |
| **Local Unix door = local authority** | Any process allowed to open the `0600` agent socket has that node's local authority; per-user auth lives above Wire |

## Development and verification

```bash
bun install --frozen-lockfile --ignore-scripts
bun run check                # typecheck, Biome lint/format, full test suite
bun run build                # standalone dist/stitchwire + macOS native sidecars
bun run check:runtime-package # pack stitchwire runtime tarball and verify isolated install
bun run check:client-package # pack @stitchwire/client and verify on Node & Bun
bun run verify               # full local verification gate
```

On macOS, `bun run check` also builds the app of the service, which needs the Xcode Command Line Tools; everything else it uses is part of macOS.

## Documentation

- [Vision](docs/VISION.md) — product direction and deliberate limits
- [Architecture and packaging](docs/architecture/product.md) — runtime, broker, agent and planes
- [Distribution and installation](docs/architecture/distribution.md) — artifacts, macOS/Linux supervision and removal
- [Machines of one person](docs/architecture/connected-machines.md) — one call that connects them, without a domain or a certificate to buy
- [Devices](docs/architecture/devices.md) — a phone with a key of its own, paired by a QR code, and the [Swift client](swift/README.md)
- [Local node enrollment](docs/architecture/enrollment.md) — repeatable admission, binding and detach
- [Diagnostics](docs/architecture/diagnostics.md) — bounded `stitchwire doctor --json`, with the same checks and exit status as text mode; scheduling stays with the operator
- [Publication inputs](docs/architecture/publication.md) — clean history-free snapshots and release gates
- [Architecture Decision Records](docs/decisions/) — why each protocol boundary exists
- [Security policy](SECURITY.md) · [Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md)

## License

[MIT](./LICENSE) © Max Listov
