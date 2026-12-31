---
title: "ADR 0016: direct mutual-TLS LAN peer lane beside broker lanes"
description: Why two inner machines on the same local network connect directly over node:tls using pinned permanent certificates from the signed fleet bundle, with broker hints and offline operation.
type: decision
status: active
created: 2026-12-30 14:22 +04:00
updated: 2026-12-31 17:31 +04:00
---

# ADR 0016: direct mutual-TLS LAN peer lane beside broker lanes

## Context

When two inner nodes sit on the same local network while their brokers run in a remote region,
every service RPC, service stream and SSH byte crosses the wide-area network twice and stops
altogether when external internet access drops.

At the same time, StitchWire's security guarantees must not weaken:

1. No broker or local network peer may spoof a node's identity or grant access outside the signed
   fleet bundle.
2. Callers must never know or branch on whether a call travelled directly or via a broker.
3. Dispatched work that loses its direct link must never be replayed automatically onto a broker.
4. `outer` nodes and paired devices must never participate in direct LAN connections.

## Decision

Add an opt-in direct peer lane (`direct:<peerNodeId>`) beside broker lanes, carrying the exact
same binary `lane-codec` frames over `node:tls` (TLS 1.3) with 4-byte length prefixes:

1. **Identity by pinned permanent certificate.** Each opting-in inner node generates one permanent
   P-256 X.509 certificate (`createOwnCertificate()`, stored `0600`) and publishes its lowercase
   hex DER SHA-256 digest in `members.<node>.directCertSha256` inside the signed fleet manifest.
   Both server and client verify the peer's exact DER SHA-256 digest (`getPeerCertificate(true).raw`)
   against the live fleet table (`secureConnection` / `secureConnect`), with TLS session tickets
   disabled (`SSL_OP_NO_TICKET`) so every reconnect performs full `CertificateVerify`.
   `Bun.serve` and `node:https` in Bun do not expose client certificates to request/upgrade
   handlers, so direct listeners run directly on `node:tls`.
2. **Bidirectional `direct:hello` before readiness.** A direct lane becomes selectable only after
   both sides validate the peer certificate and exchange `direct:hello`. Simultaneous mutual dials
   converge deterministically to one socket (`localNodeId < peerNodeId` owns the canonical
   outbound link). The side that gives a socket up says so and waits; the side that hears it closes
   once its work is done, so a call already on its way is never cut.
3. **Closed by default, private LAN only, `outer` forbidden.** `direct.enabled` defaults to
   `false` (zero port, zero certificate, zero runtime overhead). Listeners bind strictly private
   RFC 1918 / ULA `fc00::/7` interfaces (loopback only when `allowLoopback: true` is set for
   isolated tests). Outbound dials occur only when a hinted address falls inside an active local
   interface subnet, with exponential backoff reset on new hints or interface changes.
4. **Routing hints stay outside the signed bundle.** Nodes advertise private endpoints over
   protocol-2 broker lanes (`direct:announce` -> `direct:peers`, relayed only to protocol-2 inner
   nodes) and persist learned hints in `direct-peers.json` (`0600`) for offline LAN dialing across
   restarts and internet outages. Hints never vouch for identity or authorization.
   **Discovery needs no broker.** With `direct.discovery: 'mdns'` (the default once `enabled`), a node
   also answers and asks as DNS-SD `_stitchwire._tcp`, so two machines meet after an address change
   while the internet is away. It speaks when a listener opens, on wake, after a failed dial and when
   asked, and is silent in between. An answer counts only when it names a pinned certificate, comes
   from the subnet of the interface that heard it, and is dialed at its sender's address. It stays in
   memory beside the broker's hints: a false answer costs one refused handshake, replaces no known
   address, and shortens a dial backoff at most once in five seconds.
   When the network of a machine changes, or a connected peer answers from a new place, the idle
   connection is asked at once and closed if it is silent, so the lane returns without a restart.
5. **One shared execution plane; broker-only exceptions explicit.** Direct lanes feed frames into
   the node's existing `ServiceExecutor`, `StreamProducerManager`, `StreamConsumer`, and
   `SshTargetManager`. Without internet, services, service streams, and SSH work directly between
   the two machines; legacy `rpc:call` commands, `profile` streams, `events` topics, `device:*`,
   `broker:health`, `nodes:list`, and all `outer` traffic remain broker-only.
6. **Edition divergence and live revocation.** Peers exchange their `fleetSerial` in
   `direct:hello` and push newer signed `FleetBundle` copies directly over the lane through
   `FleetFollower.adoptPeerBundle()`. When editions still differ, the target decides strictly by
   its own kept signed edition (no caller-reported `edition-stale` refusal). Live bundle updates
   revoke removed/rotated peer certificates, service streams, and SSH sessions immediately.
7. **Silent-drop protection and priority framing.** Completely idle direct links send zero
   heartbeat packets. After `2 s` of silence, a pre-dispatch `direct:ping` (`250 ms` ceiling)
   verifies liveness before dispatching so a silently dropped link falls back to the broker with
   zero double execution. While work is in flight, an active watchdog (`2 s` probe / `5 s` silence
   ceiling) terminates dead links cleanly with `delivery: 'unknown'`. Outbound writes use a
   two-level priority queue (control/RPC/SSH ahead of `stream:chunk`) so unary calls stay fast
   during large file transfers.
8. **Symmetric local audit.** Caller and target nodes record `lane: 'direct:<peer>'` on service
   phase traces, `transport: 'direct'` on `service-summary`, target `stream-open`/`stream-terminal`
   and `ssh-open`/`ssh-close`, plus `direct-connect`, `direct-connect-refused`, and
   `direct-disconnect` in the node's service audit journal, and expose live peer state in
   `stitchwire status`.

## Consequences

- `FleetMemberSchema` is strict: `0.70.0` brokers and nodes reject signed editions containing
  `directCertSha256`. Every broker and bundle reader must be upgraded before publishing a manifest
  with `directCertSha256` (editions without it remain byte-for-byte identical).
- A machine that answers discovery is visible on its network as a StitchWire node. The answer holds a
  certificate digest and a port, never a node name.
