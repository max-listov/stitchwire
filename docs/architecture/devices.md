# Devices

A phone or a tablet of a person connects to a broker with a key of its own. It is a **device**, not a
node: it serves nothing, is not in the roster and is told nothing of the fleet. It calls the services
that owners opened to devices, on the machines its invitation named, and nothing else.

## Pairing

One inner machine invites; it may name others that the device will call as well.

```bash
stitchwire device invite --node rack     # this machine and rack; prints a QR code
stitchwire device list
stitchwire device revoke device-2f0c…
```

An application does the same with `client.devices.invite({ nodes: ['rack'] })` of
`@stitchwire/client` and draws the code from `link`. The link holds a credential until it is used or
expires: show it, do not log it.

1. The broker makes a device id and a code of 128 random bits, valid for five minutes and one device.
   Open invitations live in memory; a restart of the broker voids them.
2. The link names the addresses of the broker as they are now, the Bonjour name of a Mac first: it
   outlives an address from the router. It also holds the SHA-256 of the broker's certificate when the
   broker made that itself, the device id, the code and the machines.
3. The device makes its own key, 32 random bytes in base64url, stores it, and presents it with the code. The broker keeps the
   digest of the key. The same key with the same code is let in again, because the first answer may
   have been lost; another key is refused.

A broker keeps its devices in `devices.json` beside its journal, mode `0600`. Pairing and revoking
change neither the configuration nor the signed fleet bundle and need no restart. A damaged file lets
no device in, is not written over, and does not stop the fleet.

A link names the broker of one lane. Each broker keeps its own devices, so a device of two brokers
would be paired, and revoked, with each. Listing and revoking ask every broker of the machine and wait
for one that is silent until the lane deadline; `--lane` (`lane` in the client) asks one broker and
waits for no other. The link and what a device keeps are lists of brokers, each
with its own addresses, device id and key; a device uses the first one today.

## What a device may do

Two parties decide, and both have to agree:

- **the broker** holds a device to the machines of its invitation. A machine outside the list and one
  that does not exist are refused alike;
- **each machine** decides which services and operations are open, by the declaration of the service's
  owner:

```json
{
  "binding": { "service": "owner.window", "…": "…" },
  "callers": [],
  "devices": [{ "kind": "service-read" }, { "kind": "operation", "operation": "window.reset" }]
}
```

Without `devices` a service admits none. The scopes are those of `callers`; they hold for every device
that may call the machine, whichever machine invited it. An agent that is older than devices refuses a
declaration with this field, as it refuses any field it does not know: update the agent first.

The owner's handler tells a device from a node by `serviceCaller(...).device`, and one device from
another by `caller`.

A device leaves out the `revision` of a service and is served the one that stands, because an
application on a phone is updated on its own schedule. It reads an answer tolerantly, so an owner adds
a field of an answer as an optional one. A time to wait above the owner's own is shortened to it.

Each machine is asked on its own, through the broker. One that is off answers `offline` for itself; the
others go on, also when the one that invited is off.

## Revoking

Any machine of a device's list lists it and revokes it. Its connections and streams end at once, and
its key opens nothing from then on. The device is told why (`device:refused`), so that an application
asks its person to pair again and does not take it for a lost network. When the broker cannot write
its file, the device is put out and the answer says that a restart would let it back in.

## Bounds

A machine has at most 32 devices with open invitations, a device calls at most 16 machines and holds at
most 4 connections, and a broker keeps at most 256 devices. An outer node may not invite, nor be
named in an invitation.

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
