---
title: "ADR 0014: protocol-version rolling upgrades"
description: Decouple wire handshake compatibility (`WIRE_PROTOCOL_VERSION` rolling window) from release convergence (`RELEASE_VERSION`), with explicit `broker:welcome` and sequential broker rollout.
type: decision
status: accepted
created: 2026-12-05 17:13 +04:00
updated: 2026-12-05 17:13 +04:00
---

# ADR 0014: protocol-version rolling upgrades

Supersedes [ADR 0007: one fleet, one version](0007-one-fleet-one-version.md).

## Context

Under ADR 0007, broker handshakes required `parsed.version === RELEASE_VERSION`. That prevented
silent protocol skew when the fleet was small, at the cost of a mandatory fleet-wide disconnect on
every release — even when the wire contract had not changed — and made single-node canaries or
per-node rollback impossible without dropping the node off the wire.

With multi-homed fleets backed by two or more brokers, sequential broker replacement can eliminate
rollout downtime entirely as long as a broker running release `N` admits compatible agents on
release `N-1` (and vice versa) while still exposing exact release lag to operators and release
verification.

## Decision

1. **Separate wire protocol version from release version.** `WIRE_PROTOCOL_VERSION` (integer,
   starting at `1`) and `MIN_SUPPORTED_WIRE_PROTOCOL_VERSION` define the broker's admitted rolling
   window `[min, current]`. `WIRE_PROTOCOL_VERSION` increments only when an incompatible wire
   contract change lands.
2. **Authenticate first, then gate on protocol window.** `HandshakeSchema` keeps `protocolVersion`
   optional so unversioned legacy peers still pass authentication and receive an explicit audited
   `connect-refused` entry naming both release and protocol versions plus a `stranded` sighting on
   `/health`. Peers outside `[min, current]` are refused identically. Invalid `protocolVersion`
   shapes (`<= 0`, non-integer) are rejected at the schema boundary.
3. **Announce the broker's release explicitly.** Immediately after admitting a node (synchronously
   before presence broadcast), the broker sends a point-to-point `broker:welcome` frame carrying
   `{ brokerVersion, protocolVersion }`. Agents record `release.latest` from `broker:welcome`
   rather than assuming `brokerVersion === RELEASE_VERSION`. Sending point-to-point preserves the
   outer-node boundary (zero roster topology disclosed).
4. **Publish protocol capability on `/health`.** Full `/health` snapshots include
   `protocol: { current, min }` alongside `brokerVersion`, allowing rolling deployment tooling to
   verify compatibility between predecessor and target brokers, wait for live agents to reconnect
   after updating the first broker, and avoid deadlocking on deliberate protocol-bump cutovers.
5. **Keep release convergence strict.** `doctor`, `enrollment`, and post-rollout release
   verification continue to require every node to converge on the target `RELEASE_VERSION`;
   `stitchwire status` and `stitchwire nodes` report lagging, ahead, and unrankable builds
   explicitly.
