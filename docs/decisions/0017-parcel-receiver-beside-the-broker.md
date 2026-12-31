---
title: "ADR 0017: a parcel receiver beside the broker"
description: Why parts of a large file sent by a sleeping phone wait in a separate program, neither in the broker nor in third-party object storage.
type: decision
status: active
created: 2026-12-31 17:31 +04:00
updated: 2026-12-31 17:31 +04:00
---

# ADR 0017: a parcel receiver beside the broker

## Context

A phone sends a large file while its screen is off. The system uploads in the background by itself:
plain HTTPS requests with addresses known in advance, at a time it chooses, possibly after the
application was unloaded. The machine that needs the file may be asleep or off the network then.

A broker cannot carry this. Its calls and streams need both ends alive, and [ADR 0001](0001-broker-not-tunnel.md)
and [ADR 0006](0006-resume-without-a-queue.md) keep it without stored payloads.

## Decision

`stitchwire parcels --config <file>` is a separate program with its own process, directory and limits.

1. **Apart from the broker.** A full disk, a slow disk or a crash of the receiver leaves calls,
   streams and their latency alone, and a broker upgrade does not interrupt an upload. Nothing listens
   and nothing is declared until somebody starts the program.
2. **An ordinary service to the fleet.** The machine that will take the file reserves room, hears
   that a part is ready and releases it through the service `stitchwire.parcels`. Grants, limits and
   audit are the usual ones. The owner of a parcel is the authenticated node of the call, so another
   machine neither sees nor takes it.
3. **Signed addresses to the outside.** The HTTP side listens on loopback behind the existing TLS
   proxy and serves only `PUT` and `GET` of a named part. The signature covers the method, the part and
   the deadline, and is checked before a byte is read.
4. **Room is booked before an address is given.** An upload in the background is not repeated by the
   phone after a refusal in the middle. Without room nothing is booked, and the feed tells the
   machine when room appears, so nobody polls.
5. **Parts are short-lived.** A part is deleted when the machine releases it. Whatever is never taken
   goes by its deadline. The receiver keeps the bytes as they came; encrypting them is the sender's work.

## Alternatives

- **Inside the broker.** One process fewer, but payloads on disk, disk limits and long uploads would
  share the event loop and the restarts of the component that every call depends on.
- **Object storage of a cloud provider.** It has signed addresses, but adds an account, a key, a bill
  and a third party holding the file, needs a second mechanism to tell a machine that a part is ready,
  and does not work in an installation that has only its own servers.
- **Straight to the receiving machine.** It needs a reachable address and a certificate on that
  machine and fails exactly when the machine sleeps.

## Consequences

- An operator who wants uploads runs one more unit and gives it a path in the TLS proxy.
- The receiver needs free disk: `limitBytes` bounds what it holds and `keepFreeBytes` what it leaves.
- Parts already received survive a restart of the program; the loss of its disk loses them, and the
  sender uploads again.
