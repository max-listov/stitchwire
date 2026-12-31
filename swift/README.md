# StitchWire for Swift

Connects an iPhone, an iPad or a Mac application to one or more StitchWire brokers as a device
(the source checkout's `docs/architecture/devices.md`): with its own Ed25519 identity key and an
independent token per broker, to the machines that let it in. iOS 17 and macOS 14 or later. It
depends on nothing; zstd is compiled in, because the system has none.

```swift
// Package.swift: from the npm package `@stitchwire/client`, which carries these sources, or a checkout
.package(name: "StitchWire", path: "node_modules/@stitchwire/client/swift")
```

## Pair once

The person runs `stitchwire device invite` on a machine, or sees the code in your application there.
The link (version 2) lists up to four brokers. Scan it, and pass the text:

```swift
let vault = WireKeychain(service: "com.example.notes")
let connection = try await WireConnection.pair(link: scanned, name: UIDevice.current.name, vault: vault)
```

`pair` creates an Ed25519 key pair in `vault`, derives `connection.device` (`device-<20 hex>`) from
its public key, and pairs with every reachable broker in the link using an independent random token
per broker. A version-1 link is refused with `WireError.pairingLinkIsOlder`; a newer version throws
`WireError.pairingLinkIsNewer`.

On every later launch:

```swift
guard let connection = try await WireConnection.restore(from: vault) else { return showPairing() }
```

Accesses stored by an earlier single-broker release continue to restore and connect without pairing
again.

### Add another broker without a QR code

If a broker was offline during initial pairing or added later, ask a machine for a `forDevice` link
and pass it to `add(link:)`:

```swift
try await connection.add(link: additionalBrokerLink)
```

`add(link:)` proves the same Ed25519 key to the new broker(s), stores their tokens in `vault`, and
keeps the active connection running.

`WireError.turnedAway(.unknownDevice)` is reported only when **every** configured broker turns this
device away: call `vault.forget()` and pair again.

`connection.device` is the name every machine and broker knows this device by. A service sees it as
the caller of every call. Compare it with the device named in anything the person is asked to sign.

## Call

```swift
let desk = connection.machine(connection.nodes[0])
let (status, body) = try await desk.open("example.notes", "list", Data("{}".utf8), false, 10)
for try await piece in body { … }
```

The five arguments are the service, the operation, the input as JSON, whether the answer goes on, and
the seconds to wait. A refusal of the service is an answer with its status and body. `machine(_:).open`
fits the `StitchServiceTransport` of a client that StitchKit generates from a contract; make one such
client for each machine:

```swift
let client = StitchClient(transport: StitchServiceTransport(open: desk.open))
```

| Thrown | Meaning |
| --- | --- |
| `URLError(.cannotConnectToHost)` | Nothing was sent: no connection, or this machine is off |
| `URLError(.networkConnectionLost)` | It broke later, or the stream reached its longest time; the call may have been carried out |
| `URLError(.timedOut)` | No answer in time; the call may have been carried out |
| `CancellationError` | The task was cancelled, and the service was told |
| `WireError` | Repeating it does not help; `busy` clears on its own, and `answerTooLarge` asks for a smaller question |

A stream is taken from the wire as it is read. Leaving the loop, cancelling the task or releasing the
body ends it at the service. A reader that takes nothing for half a minute loses the stream.

## Stay connected and fail over

`WireConnection` keeps a single active connection at a time so secondary brokers do not spend battery.
When connecting, it dials the broker that worked last immediately and starts every other broker after
a 1-second head start; the first broker to admit the device wins and stays active until it fails (it
does not switch back on its own).

If a call or stream open is waiting and nothing arrives from the server for 5 seconds, the link
probes the WebSocket immediately (3-second timeout) instead of waiting out the 30-second call
deadline, detects a silently dead server, fails the in-flight call honestly with
`URLError(.networkConnectionLost)` (never retrying a write), and switches to another broker for
waiting and subsequent calls.

`await connection.states()` gives the state to show. `await connection.close()` ends it; the key
stays in the Keychain of this device alone and is readable after the first unlock. Pass
`accessGroup` to share it with an extension.

## Check

```bash
swift test                                     # frames and links
bun test ../test/swift-client.test.ts          # single-broker Swift acceptance on a Mac
bun test ../test/device-multi-broker.test.ts   # multi-broker failover, add(link:), and v1 continuity
```
