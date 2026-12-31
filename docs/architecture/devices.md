# Devices

A phone or a tablet of a person connects to StitchWire brokers with an Ed25519 identity key of its
own and an independent per-broker session token. It is a **device**, not a node: it serves nothing,
is not in the roster and is told nothing of the fleet. It calls the services that owners opened to
devices, on the machines its invitation named, and nothing else.

## Pairing

One inner machine invites across all of its connected brokers at once; it may name other machines
that the device will call as well.

```bash
stitchwire device invite --node rack                # this machine and rack across all brokers; prints a QR code
stitchwire device invite --node rack --allow read   # read-only device across all brokers
stitchwire device list
stitchwire device revoke device-2f0c…
```

An application does the same with `client.devices.invite({ nodes: ['rack'], permissions: ['read'] })`
of `@stitchwire/client` and draws the code from `link`. The link holds one-time credentials until
they are used or expire: show it, do not log it.

1. The inviting machine generates one shared invitation id (`invite-<20 hex>`) and asks every
   broker lane in parallel. Each answering broker mints its own 128-bit random pairing code, valid
   for five minutes and one device. Open invitations live in memory; a restart of a broker voids
   them. Brokers that did not answer (or refused) are reported in `unanswered`; if none answered,
   the invitation fails.
2. The link (version `2`) carries up to four answering brokers, each with its reachable addresses
   (a Mac's Bonjour name first, when applicable), the SHA-256 of its self-signed certificate if any,
   and its own one-time code, plus the allowed machines and the earliest expiry. No broker names the
   device id.
3. On first pairing, the device generates an Ed25519 key pair in its vault, derives its immutable
   device id `device-<20 hex>` from the SHA-256 of the 32-byte raw public key, and draws an
   independent 32-byte random session token for each broker. To each broker in the link it presents
   the device id, token, one-time code, display name, raw public key and an Ed25519 signature over
   `stitchwire-device-pair:v2\n<code>\n<device>`. Each broker verifies that the id matches the key
   and the signature is valid before recording the token digest, `pairedAt` and `invitation`.
   Because every broker mints its own random code, a signature produced for one broker cannot be
   replayed on another. Re-presenting the same token after a lost welcome succeeds; any other key
   or signature is refused.

A broker keeps its authoritative devices in `devices.json` beside its journal, mode `0600`, holding
only access-controlling fields (`id`, `name`, `invitedBy`, `nodes`, `tokenSha256`, `pairedAt`, plus
`permissions` only when restricted). Non-authoritative metadata (`lastSeenAt` and `invitation`) is
kept in a separate `device-metadata.json` (`0600`) beside it so unrestricted `devices.json` stays
strictly readable by `0.70.0` on rollback, while `0.70.0` refuses a file with restricted devices
fail-closed, and missing or damaged `device-metadata.json` never blocks device admission.
Pairing and revoking change neither the configuration nor the signed fleet bundle and need no
restart. `lastSeenAt` is updated in memory on connect, call, stream open and disconnect, written to
`device-metadata.json` at most once every five minutes per device (never on every request) and
flushed once on clean broker shutdown so restarts preserve it. A damaged `devices.json` lets no
device in, is not written over, and does not stop the fleet.

### Adding another broker without a QR code

When a broker was offline during initial pairing or added later, an already-paired device can ask a
machine for a follow-up link restricted to its own device id:

```bash
stitchwire device invite --for-device device-2f0c… --node rack
```

`client.devices.invite({ forDevice, nodes })` reads the device's earliest `pairedAt` from a living
broker (unless `pairedAt` is supplied explicitly), invites only the brokers that do not yet hold the
device (or the single `--lane` named), and returns a version-2 link bound to that `forDevice`. Any
other device attempting to redeem that link is refused without spending the invitation, and the new
broker stores the preserved `pairedAt` so time-bounded trust windows on services do not reopen. On
the client, `connection.add(link:)` pairs the new broker(s) and appends them to the vault without
dropping the active connection.

### Continuity with single-broker v1 access

Devices paired before link version 2 remain listed in `devices.json` and reconnect with their
existing token (`device: {}`). New clients refuse a version-1 link with `pairingLinkIsOlder` so the
operator updates the machine; a new machine refuses to build a version-2 link from a legacy v1
broker and tells the operator to update the broker first.

## What a device may do

Two parties decide, and both have to agree:

- **the broker** holds a device to the machines of its invitation and stamps its optional
  `permissions` set onto forwarded calls and streams. A machine outside the list and one that does
  not exist are refused alike; a caller may never supply `devicePermissions` itself, and calls from
  a restricted device to a protocol-1 node that cannot enforce them are refused fail-closed;
- **each machine** decides which services and operations are open, by the declaration of the service's
  owner:

```json
{
  "binding": { "service": "owner.window", "…": "…" },
  "callers": [],
  "devices": [
    { "kind": "service-read" },
    { "kind": "operation", "operation": "window.reset" },
    { "kind": "operation", "operation": "window.approve", "permission": "approve" }
  ]
}
```

Without `devices` a service admits none. When a device was invited without `permissions`, every
scope in `devices` holds as before. When a device was invited with `permissions` (for example
`["read"]`), each matching scope must require a permission in that set: absent an explicit
`permission` on the scope, `service-read` requires `"read"` and an `operation` scope requires the
descriptor operation's `effect` (`"read"` or `"write"`). Adding another broker with `--for-device` preserves the device's existing `permissions`
automatically and refuses conflicting overrides; when no connected broker holds `forDevice`,
permissions must be named explicitly (`--allow <name>` or `--allow-all` / `permissions: null`) so a
restricted device can never be widened silently.

The owner's handler tells a device from a node by `serviceCaller(...).device`, and one device from
another by `caller`.

A device leaves out the `revision` of a service and is served the one that stands, because an
application on a phone is updated on its own schedule. It reads an answer tolerantly, so an owner adds
a field of an answer as an optional one. A time to wait above the owner's own is shortened to it.

Each machine is asked on its own, through whichever broker the device currently holds. One that is
off answers `offline` for itself; the others go on, also when the one that invited is off.

## Listing and revoking

`list` asks every broker (or `--lane`) and merges answers into one row per device with the earliest
`pairedAt`, latest `lastSeenAt`, `connected` (`true` if connected on at least one broker), effective
`permissions` (`null` when unrestricted), `invitations`, and a per-broker `brokers` array (`lane`,
`paired`, `connected`, `pairedAt`, `lastSeenAt`, `permissions`); silent brokers are listed in
`unanswered`.

`revoke` asks every broker (or `--lane`). Any machine of a device's list may revoke it. On answering
brokers, active connections and streams end at once (`device:refused` with `unknown-device`) and its
key opens nothing from then on. Any broker that did not answer is recorded in `revoked-devices.json`
(`0600`, beside `agent.sock`) and returned in `pending`:

- while any broker stays in `pending`, the machine rejects incoming calls and streams from that
  device locally across every broker, including after an agent restart;
- as soon as a silent broker reconnects, the agent delivers `device:revoke` on the connect event and
  clears that lane from `revoked-devices.json` once acknowledged.

## Bounds

A machine has at most 32 devices with open invitations, a device calls at most 16 machines and holds at
most 4 connections per broker, a broker keeps at most 256 devices, and one pairing link carries up to
4 brokers. An outer node may not invite, nor be named in an invitation.

## On the wire

A device connects as a node does, with `device` in its handshake, and may send only `service:call`,
`service:cancel`, `stream:open`, `stream:window` and `stream:cancel`; no other handler is bound to its
connection. Both opening frames say `device: true`, which the broker holds to the connection, so the
serving machine can rely on it.

The producer of a device's stream sends `stream:head` with the owner's HTTP status before the first
chunk. The device knows at once that a quiet feed is open, and a refusal of the owner comes with its
status and body.

An answer over the byte limit of its operation is refused with `exceeded: "response"`, so that an
application can ask for less. Only a device is told: a node of an earlier release would not read it.

The client for iPhone and Mac is the Swift package in [`swift/`](../../swift/README.md). It ships inside
`@stitchwire/client`, because SwiftPM takes no package from a folder of a repository, and so an
application has it at the version of the SDK its service uses.
