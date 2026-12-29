# StitchWire for Swift

Connects an iPhone, an iPad or a Mac application to a StitchWire broker as a
device (the source checkout's `docs/architecture/devices.md`): with its own key, to the machines that let it in. iOS 17 and
macOS 14 or later. It depends on nothing; a decoder of zstd is compiled in, because the system has none.

```swift
// Package.swift: from the npm package `@stitchwire/client`, which carries these sources, or a checkout
.package(name: "StitchWire", path: "node_modules/@stitchwire/client/swift")
```

## Pair once

The person runs `stitchwire device invite` on a machine, or sees the code in your application there.
Scan it, and pass the text:

```swift
let vault = WireKeychain(service: "com.example.notes")
let connection = try await WireConnection.pair(link: scanned, name: UIDevice.current.name, vault: vault)
```

On every later launch:

```swift
guard let connection = try await WireConnection.restore(from: vault) else { return showPairing() }
```

`WireError.turnedAway(.unknownDevice)` means that the device was revoked: call `vault.forget()` and
pair again.

`connection.device` is the name the machines know this device by, from the QR code. A service sees it as the
caller of every call. Compare it with the device named in anything the person is asked to sign.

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

## Stay connected

A connection makes itself again: when the network changes, when the application returns to the screen,
and after the broker restarts. `await connection.states()` gives the state to show. A call made while
it reconnects waits for the outcome of that attempt. Streams are not reopened here: only the caller
knows whether its feed begins with a full state. The client StitchKit generates opens its feeds again by
itself, and tells a current state from an old one. `await connection.close()` ends it; the key stays.

The key is in the Keychain of this device alone and is readable after the first unlock. Pass
`accessGroup` to share it with an extension.

## Check

```bash
swift test                                # frames and links
bun test ../test/swift-client.test.ts     # against a real broker, in a checkout on a Mac
```
