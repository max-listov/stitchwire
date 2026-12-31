---
title: "ADR 0015: one narrow SSH byte-stream exception for NAT-behind terminals"
description: Why StitchWire allows one tightly bounded bidirectional byte stream strictly to a consenting target node's own loopback sshd, and which tunnel/VPN capabilities remain permanently closed.
type: decision
status: active
created: 2026-12-29 19:15 +04:00
updated: 2026-12-29 19:15 +04:00
---

# ADR 0015: one narrow SSH byte-stream exception for NAT-behind terminals

## Context

[ADR 0001](0001-broker-not-tunnel.md) rejected general tunnels, VPNs and reverse SSH tunnels in
favour of a stateless broker that routes typed commands, services, streams and events over outbound
connections.

That boundary fits automated calls and background services, where the broker enforces policy on
typed envelopes and the serving node runs only declared commands or local service descriptors. It
does not fit an interactive operator terminal to a machine behind NAT that has no reachable public
address:

1. Routing terminal keystrokes through typed broker RPC or service calls exposes every character to
   the broker, and the broker itself writes the caller identity on forwarded service requests.
2. Implementing custom end-to-end host verification, user authentication and session encryption
   inside StitchWire would duplicate decades of hardened SSH cryptography and key management.

## Decision

Allow **one** narrow exception to ADR 0001: a bidirectional, credit-bounded byte stream inside
protocol version 2 (`ssh:open`, `ssh:accept`, `ssh:data`, `ssh:window`, `ssh:half-close`,
`ssh:close`) exposed on the caller node as an `ssh` `ProxyCommand` (`stitchwire ssh-proxy <node>`).

StitchWire carries only reachability through NAT and admission; OpenSSH owns host-key verification,
user authentication and end-to-end encryption.

Every part of the exception is closed by default and strictly bounded:

1. **Fixed SSH-only destination on the target.** The caller supplies only `to` (a target node id) —
   never a host, IP address, port or Unix socket path. The accepting agent connects strictly to its
   own loopback `127.0.0.1:<ssh.port>` (default `22`) and waits for an RFC 4253 `SSH-` server
   identification banner before acknowledging `ssh:accept` or forwarding a single byte from the
   caller. Non-SSH listeners on that port are refused without receiving caller payload.
2. **Explicit dual opt-in.**
   - On the broker / fleet manifest: an explicit named-pair `ssh: true` grant (`from` → concrete
     `to`, never `to: '*'`, never `outer` callers, never paired devices). Neither `service-read`,
     `commands`, `stream`, installation, upgrade nor enrollment grants SSH.
   - On the target node: local `ssh.enabled: true` (default `false`) and explicit
     `ssh.allowCallers` list. Fleet bundle projection never modifies `node.ssh`. A node with
     `ssh.enabled: false` (and no running `sshd`) refuses every session even if a broker is
     compromised.
3. **Host-key and key-only authentication boundary.** Because the broker sets the caller name on
   forwarded frames and local `sshd` sees every proxied connection as arriving from `127.0.0.1`,
   `allowCallers` is defence in depth against misconfiguration, not cryptographic proof against a
   compromised broker. Targets enabling SSH must require public-key authentication (no passwords),
   and callers must pin host keys (`StrictHostKeyChecking yes`) and keep idle sessions alive with
   `ServerAliveInterval 30`:

   ```sshconfig
   Host remote-machine
     User operator
     ProxyCommand stitchwire ssh-proxy remote-machine
     StrictHostKeyChecking yes
     ServerAliveInterval 30
   ```

4. **Stateless, bounded broker forwarding.**
   - Two independent credit windows per session (default `256 KiB` each direction, capped at
     `1 MiB`; max chunk `32 KiB`, bounded by the negotiated window), no zstd compression on `ssh:*`
     frames, immediate flush with `TCP_NODELAY`.
   - Sender identity is bound to the authenticated socket; frames carrying an unknown or foreign
     `sessionId` are dropped/refused, and duplicate `sessionId` opens are refused.
   - Finite deadlines on every session ([ADR 0009](0009-a-state-without-a-deadline.md)): default
     `maxLifetimeMs` of 24 hours, `idleTimeoutMs` of 1 hour, `slowConsumerTimeoutMs` of 30 seconds
     (armed whenever remaining credit falls below a chunk and a quarter of the window), and bounded
     concurrency (default `4` per caller-target pair, `16` per target node, `64` broker-wide).
   - Immediate teardown (`ssh:close`) on broker/lane disconnect or live grant revocation (including
     in-flight opens and active sessions when a newer signed fleet edition removes `ssh: true`),
     with no replay or buffering.
   - Drop-in declaration updates (`services.d/`, `events.d/`) do not restart agents or brokers and
     leave open SSH sessions untouched. Fleet editions that rewrite `broker.json` or `node.json`
     currently reload the affected process, which disconnects open SSH sessions (until hot config
     reload without restart is introduced).
   - Audit records on broker and target log session open and close metadata (caller, target,
     kernel-verified caller process from the calling node's Unix door `onUpgrade`, duration,
     bytes, reason) and never log stream contents.

## Upgrade order

Pre-0.71 (`0.70.0`) runtimes validate fleet manifests with a strict schema that rejects any edition
containing `ssh: true`. Operators **must** upgrade every broker and every node that reads the fleet
bundle to a protocol-2 release with SSH manifest support **before** publishing a fleet edition that
grants `ssh: true`.

## What this exception does NOT open

- No arbitrary TCP port forwarding, SOCKS proxy, UDP forwarding, L3 VPN or caller-chosen endpoints.
- No default SSH access on any machine; machines whose policy forbids remote terminals keep
  `ssh.enabled: false` and `sshd` disabled.
- No broker-side terminal decoding, session recording or custom encryption layer.

## Consequences

- Operators and automation can reach NAT-behind machines with standard `ssh` and `ProxyCommand`
  without opening inbound ports, running a third-party VPN daemon or weakening host-key checks.
- The broker remains stateless, memory-bounded and blind to terminal contents.
- All non-SSH traffic keeps the typed command, service, stream and event boundaries of ADR 0001 and
  [ADR 0011](0011-four-planes-four-mechanisms.md).
