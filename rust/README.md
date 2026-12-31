# stitchwire-client (Rust)

Minimal blocking Rust client and owner service ingress for the StitchWire local Unix door
(`agent.sock`). No TLS, no WebSocket and no async runtime: the local StitchWire agent holds all
broker connections and credentials.

## Depend from a source checkout

```toml
[dependencies]
stitchwire-client = { path = "../stitchwire/rust" }
```

Dependencies: `base64`, `libc`, `serde`, `serde_json`, `uuid`.

## Capabilities

- **Default paths:** `default_wire_socket_path`, `default_config_dir`, `default_state_dir`,
  `default_service_drop_in_dir`, `default_event_drop_in_dir` matching the TypeScript SDK rules.
- **Status:** `client.status(cancel)` returns both the forward-compatible parsed `StatusResult`
  (including optional `nodes[*].country`) and the untouched raw `serde_json::Value`.
- **Publishing:** `EventPublisher` manages a UUIDv4 `boot_id` and per-topic monotonic `seq`.
  `publish` returns `Err(NotSent)` on pre-send errors and `PublishOutcome::{Accepted, Refused, DeliveryUnknown}`
  after request bytes reach the socket.
- **Following:** `client.follow(topic, opts)` reconnects across agent restarts, emits `State`,
  `Missed`, `Event` and `Gap`, supports `silence_timeout` and `on_permanent_failure`, and stops
  immediately from another thread via `CancelToken`.
- **Service calls:** `invoke_service` (unary) and `open_service_stream` (NDJSON streaming).
- **Owner service side:** `write_service_declaration_file`, `write_service_descriptor_file`,
  `ServiceIngress` and bounded-concurrency `ServiceIngressServer` (`0600` Unix socket, fixed worker
  pool returning HTTP `503` above `max_inflight`, exact `createServiceIngress` 400 refusal details).
- **Panic safety:** the library denies `unwrap`, `expect`, `panic` and unchecked indexing via
  Clippy lints and is safe under `panic = "abort"`.

## Check

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```
