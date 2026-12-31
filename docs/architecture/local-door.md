---
title: Local Unix door protocol
description: HTTP-over-Unix routes, NDJSON frames, errors, bounds and owner service ingress for agent.sock.
type: architecture
status: active
created: 2026-12-30
updated: 2026-12-30 22:55 +04:00
---

## Overview

One StitchWire node agent per machine owns all broker connections, TLS sessions and node credentials.
Local applications talk to that agent over a private `0600` Unix domain socket (`agent.sock`) using
plain HTTP/1.1 over Unix sockets: no TLS, no WebSocket, no bearer tokens and no broker URLs on the
client side.

Every JSON response from a versioned door route carries `"v": 7` (`LOCAL_API_VERSION = 7`). A client
that sees another integer `v` fails with code `version` instead of guessing field semantics.

## Default socket and drop-in paths

Path resolution is evaluated at call time, never cached at import:

- **Environment overrides** (verbatim, empty counts as unset; relative paths or embedded NUL bytes
  are refused):
  - `STITCHWIRE_AGENT_SOCKET` overrides the door socket path directly.
  - `STITCHWIRE_STATE_DIR` overrides the state directory (`<state>/agent.sock`).
  - `STITCHWIRE_CONFIG_DIR` overrides the config directory (`<config>/node.json`).
- **Account layout** (`kind: "user"`, macOS and non-root Linux, or Linux root with an overridden
  `HOME` that differs from the account home):
  - Config: `<home>/.config/stitchwire`
  - State: `<home>/.local/state/stitchwire`
  - Socket: `<home>/.local/state/stitchwire/agent.sock`
- **Linux machine layout** (`kind: "machine"`, Linux with `euid == 0` and account home):
  - Config: `/etc/stitchwire`
  - State: `/var/lib/stitchwire/state`
  - Socket: `/var/lib/stitchwire/state/agent.sock`
- **Drop-in declarations:** only a configuration file named `node.json` has default drop-in folders
  beside it (`services.d/` and `events.d/`). Directories must be real directories (never symlinks)
  owned by the agent UID and not group- or world-writable (`mode & 0o022 == 0`); files are written
  atomically at mode `0600`.

## Routes

All requests use HTTP/1.1 against host `wire.invalid` with `Accept: application/json, application/x-ndjson`
and `Content-Type: application/json` for `POST` bodies. Redirects are never followed.

| Method | Path | Response Content-Type | Versioned (`v: 7`) | Purpose |
| --- | --- | --- | --- | --- |
| `GET` | `/wire/status` | `application/json` | Yes | Node identity, lanes, roster (`nodes` with optional `country`), declarations and admission limits |
| `POST` | `/wire/state` | `application/x-ndjson` | Yes | Push stream of complete non-volatile door state snapshots on connect and on state changes |
| `POST` | `/wire/call` | `application/json` | Yes | Invoke an allowed command on a target node |
| `POST` | `/wire/stream` | `application/x-ndjson` | Yes | Open a bounded profile stream or service stream (`source.kind = "service"`) |
| `POST` | `/wire/events/publish` | `application/json` | No | Publish one bounded event on a declared topic |
| `POST` | `/wire/events/subscribe` | `application/x-ndjson` | Yes | Subscribe to live events with explicit gaps and optional lifecycle frames |
| `POST` | `/wire/services/invoke` | `application/json` | Yes | Invoke one granted unary operation on a target service |
| `POST` | `/wire/peer-observation` | `application/json` | Yes | Bounded native caller-to-peer RTT observation |
| `POST` | `/wire/broker-health` | `application/json` | No | Read one broker's `/health` snapshot over the agent's own lane |
| `POST` | `/wire/devices/invite` | `application/json` | No | Issue a one-time pairing invitation for a device |
| `GET` | `/wire/devices` | `application/json` | No | List paired devices |
| `POST` | `/wire/devices/revoke` | `application/json` | No | Revoke a paired device |

Optional trace header on `/wire/services/invoke`: `x-stitchwire-trace-id` (UUID).

## Bounds

| Constant | Bytes / ms | Applies to |
| --- | --- | --- |
| `DOOR_MAX_REQUEST_BYTES` | `8_388_608` (8 MiB) | Maximum encoded HTTP request body to the local door |
| `DOOR_MAX_RESPONSE_BYTES` | `54_525_952` (52 MiB) | Maximum unary JSON response body read from the door |
| `DOOR_MAX_FRAME_BYTES` | `524_288` (512 KiB) | Maximum single NDJSON line on `/wire/state`, `/wire/stream` and `/wire/events/subscribe` |
| `MAX_EVENT_BYTES` | `262_144` (256 KiB) | Maximum UTF-8 event payload (`data`) on `/wire/events/publish` |
| `MAX_STREAM_CHUNK_BYTES` | `32_768` (32 KiB) | Maximum decoded byte length per stream `chunk` |
| `MAX_STREAM_TOTAL_BYTES` | `2_147_483_648` (2 GiB) | Maximum cumulative bytes across a stream |
| `MAX_STREAM_TIMEOUT_MS` | `900_000` (15 min) | Maximum stream lifetime |
| `SERVICE_MAX_REQUEST_BYTES` | `1_048_576` (1 MiB) | Maximum UTF-8 service request `payload` |
| `SERVICE_MAX_RESPONSE_BYTES` | `1_048_576` (1 MiB) | Maximum unary UTF-8 service response `payload` |
| `SERVICE_MAX_TIMEOUT_MS` | `30_000` (30 s) | Maximum unary service timeout and ingress body read deadline |
| `SERVICE_MAX_INFLIGHT` | `128` | Maximum concurrent in-flight service calls per service binding |
| `SERVICE_MAX_DECLARATION_BYTES` | `65_536` (64 KiB) | Maximum size of a `services.d/*.json` declaration file |
| `SERVICE_MAX_DESCRIPTOR_BYTES` | `262_144` (256 KiB) | Maximum size of a service descriptor file |

## NDJSON streaming frames

Streaming routes (`/wire/state`, `/wire/stream` and `/wire/events/subscribe`) return HTTP `200` with
`Content-Type: application/x-ndjson`. Every frame is one strict UTF-8 JSON object terminated by
`\n` (`0x0a`), bounded by `DOOR_MAX_FRAME_BYTES`, carrying `"v": 7`. The door may emit blank
`\n` keep-alive lines at open (to flush headers immediately) and while quiet; clients skip empty
lines. An EOF without a trailing newline or without a declared terminal frame is `unexpected-eof`
(transient), never a normal close.

### `/wire/state` frames

Discriminated by `kind`:

- **State** (`kind: "state"`): `{ v, kind: "state", state }`, where `state` is a complete
  non-volatile snapshot carrying `v`, `nodeId`, `version`, `serves`, `connected`, `lanes`, `nodes`
  (with per-node `lanes[]` showing which broker lanes see the peer online), `allow`, `streams`,
  `events` (without volatile subscription/publish counters), `services`, `bundle` (without
  observation timestamps), `admission` and optional `devices`. Emitted immediately on connect and
  only when an agent event changes the snapshot; slow readers coalesce intermediate snapshots in a
  single-frame slot. `allow[].present`/`cwdPresent` and `streams[].present`/`cwdPresent` are read
  from disk when a snapshot is built with no file watcher on command binaries, so a command file
  appearing or disappearing on disk shows up together with the next state event rather than on its
  own.
  - **Peer departure semantics:** `nodes[].online === false` (or an empty `nodes[].lanes`) is an
    **advisory hint, never a takeover or fencing right**: during a network partition or host sleep
    the remote machine may still be alive and running locally. Losing one broker lane narrows
    `nodes[].lanes` while keeping `online: true` as long as another broker lane still sees the peer.
    A broker restart is distinguishable from all peers departing because the broker lane itself
    transitions through `connected: false` / `presence: "disconnected"` and returns with a newer
    `observingSince` and `departure: null`, whereas peers leaving a live broker keep
    `lane.connected === true`, preserve `observingSince`, and carry a non-null `departure`.
- **End** (`kind: "end"`, terminal): `{ v, kind: "end", reason: "shutdown" }` when the local agent
  is draining or restarting.

### `/wire/stream` frames

Discriminated by field presence:

- **Chunk** (has `"data"`): `{ v, streamId, from, seq, channel ("stdout"|"stderr"|"data"), encoding: "base64", data, bytes, cursor }`.
  Strict RFC 4648 base64 with zero whitespace and exact decoded byte length equal to `bytes`; `seq`
  starts at `0` and increments by `1`.
- **End** (has `"lastSeq"`, terminal): `{ v, streamId, from, lastSeq, code, reason, cursor, planned?: true }`.
  `lastSeq` equals the last delivered chunk sequence (`-1` when zero chunks arrived). `planned: true`
  marks a planned post-header `lifetimeMs` rotation.
- **Error** (otherwise, terminal): `{ v, streamId, from, failure, refusal, retryAfterMs, transportCause, reason, detail, delivery?: "not-dispatched" | "unknown" }`.
  Once any chunk has been delivered, delivery certainty is always `"unknown"`, never `"not-dispatched"`.

### `/wire/events/subscribe` frames

Discriminated by field presence:

- **Subscription lifecycle** (has `"subscriptionState"`, only when `lifecycle: true` was requested):
  `{ v, subscriptionId, topic, subscriptionState ("opening"|"ready"), lanes }`. Receiving one when
  `lifecycle` was not requested is `invalid-response`.
- **Event** (has `"data"`): `{ v, subscriptionId, topic, producer, bootId, seq, observedAt, cursor, encoding: "base64", data, bytes }`.
  Strict base64 decoding matching `bytes`; sequence continuity is validated per producer and `bootId`.
- **Gap** (has `"fromSeq"`): `{ v, subscriptionId, topic, producer, bootId, fromSeq, toSeq, reason, nextBootId? }`.
  Requires `toSeq >= fromSeq`; `reason == "boot-change"` requires `nextBootId != bootId`, and all
  other reasons forbid `nextBootId`.
- **Error** (otherwise, terminal): `{ v, subscriptionId, topic, from: "broker", failure, refusal, retryAfterMs, transportCause, detail }`.

## Publish delivery certainty

`/wire/events/publish` returns `EventAck` (`{ ok, failure, refusal, retryAfterMs, transportCause, detail, localDelivery? }`).
Clients expose three distinct post-connect outcomes plus pre-send failures:

1. **Pre-send failure (`not-sent`)**: socket unavailable, access denied, local validation error or
   write aborted before any byte left the client. Safe to retry once the cause clears.
2. **Accepted (`ok: true`)**: the agent accepted or delivered the event (with optional `localDelivery`
   counts when offline local subscribers received it).
3. **Refused (`ok: false`)**: explicit rejection with `{ failure, refusal, retryAfterMs, transportCause, detail }`.
4. **Delivery unknown (`unknown`)**: timeout, EOF, socket reset or non-200 HTTP error occurred
   after request bytes were written to the Unix socket. Callers must not retry blindly without
   idempotency.

## Owner service ingress

When the node agent dispatches a granted service call to an owner's `0600` Unix socket, it sends
an HTTP/1.1 `POST` to the binding's `endpointPath` with optional header `x-stitchwire-trace-id`
and a version 1 JSON envelope (`ServiceIngress`):

```json
{
  "v": 1,
  "id": "<uuid>",
  "caller": "<node-or-device-id>",
  "device": true,
  "callerProcess": { "pid": 123, "uid": 501, "pidVersion": 1, "executable": "/path", "name": "app" },
  "service": "<service-id>",
  "revision": "<revision>",
  "operation": "<operation-id>",
  "payload": "<json-string>"
}
```

`device` and `callerProcess` are optional (`device: true` only for paired devices; `callerProcess`
only when verified by the calling node's kernel). The owner ingress validates the envelope before
invoking any handler and answers HTTP `400` with `{"error":"invalid-request","detail":"<reason>"}`:

| Condition | Exact `detail` |
| --- | --- |
| Method is not `POST` | `service requests are POST envelopes` |
| `Content-Length` or body exceeds descriptor envelope ceiling | `service envelope exceeds the descriptor request limit` |
| Envelope body not completed within `bodyTimeoutMs` | `service envelope was not read within its deadline` |
| Body stream read error or invalid UTF-8 | `service envelope could not be read` |
| Body is not valid JSON | `service envelope is not JSON` |
| Envelope fails `ServiceIngress` v1 schema | `service envelope is not a version 1 ingress` |
| `service` does not match descriptor | `service is not served here` |
| `revision` does not match descriptor | `service revision is not served here` |
| `operation` is not declared in descriptor | `operation is not declared` |
| `payload` UTF-8 bytes exceed `operation.limits.requestBytes` | `payload exceeds the operation request limit` |

## Errors and failure classification

Door HTTP errors map status `404` to client code `unsupported` and all other non-2xx statuses to
`http` (with `status` recorded). Client error codes are: `invalid-request`, `closed`, `capacity`,
`cancelled`, `timeout`, `unavailable`, `permission`, `transport`, `http`, `unsupported`, `version`,
`invalid-response`, `limit`, `unexpected-eof`.

All clients classify Wire errors, service outcomes, call results, stream ends/errors, event errors
and publish acks with one shared rule set verified against
`packages/contracts/fixtures/door-contract-examples.json`: `retry: "safe"` is granted only when
`permanence == "transient"` and `delivery == "not-dispatched"`. Non-caller cancellations
(`broker-shutdown`, `agent-shutdown`, `lane-disconnect`, `target-disconnect`, non-caller deadlines)
classify as `transient` (`idempotent-only` on `unknown` delivery), while caller cancellations stay
`cancelled`.

## Cross-language parsing notes

- **Permissive reading of trusted agent responses in Rust:** the Rust client intentionally reads
  responses emitted by the local trusted agent (`/wire/status`, `/wire/events/*`, `/wire/stream`,
  `/wire/services/invoke`) more permissively than TypeScript's strict door schemas, so additive
  fields or wider numeric values (including `StreamEndFrame.code` values above `i32::MAX`, decoded
  as `i64`) never break older Rust consumers, while framing, UTF-8/base64, identity, and refusal
  invariants remain strictly enforced.
- **JSON parser edge differences on service ingress:** both TypeScript (`JSON.parse`) and Rust
  (`serde_json`) enforce strict `ServiceIngress` v1 envelope validation (including strict
  5-key `callerProcess`, forbidden `callerProcess: null` / `device: null`, and `SLUG_PATTERN`
  `caller` node IDs). Four low-level JSON parser differences remain by language design:
  1. Lone UTF-16 surrogates (for example `"\ud800"`) — accepted by JS `JSON.parse`, rejected by
     `serde_json` because Rust strings are strictly valid UTF-8.
  2. Floating-point overflow literals (`1e999`) — coerced to `Infinity` by JS `JSON.parse`,
     rejected by `serde_json`.
  3. Deep nesting (`>= 200` nested arrays/objects) — accepted by JS `JSON.parse`, rejected by
     `serde_json`'s default 128-level recursion limit to prevent stack exhaustion.
  4. Leading UTF-8 BOM (`\uFEFF`) before the opening `{` — rejected by JS `JSON.parse` (and by
     `serde_json`, whereas some HTTP helpers strip UTF-8 BOM when decoding text).
- **Caller half-close (`shutdown(SHUT_WR)`) on macOS vs Linux:** when a caller closes only its
  write half of the local Unix socket while a Rust `ServiceIngressServer` handler is running,
  macOS raises `POLLHUP` immediately and treats the caller as departed (cancelling the per-request
  `CancelToken`), whereas on Linux `shutdown(SHUT_WR)` does not raise `POLLHUP` and the request
  stays alive until full socket close.
