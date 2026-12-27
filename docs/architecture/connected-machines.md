---
title: Machines of one person
description: How one call connects a person's machines into a fleet of their own, without a domain, a bought certificate or a file to carry.
type: architecture
status: active
created: 2026-12-26 09:28 +04:00
updated: 2026-12-26 09:28 +04:00
---

# Contract

`connectMachines` of `@stitchwire/client/connect` connects the machine it runs on with others that the
caller can already run a command on, as a rule over SSH. The person copies, types and buys nothing.

```ts
import { connectMachines } from '@stitchwire/client/connect';

const outcome = await connectMachines({
  here: { name: 'laptop', run: runHere },
  others: [{ name: 'server', addresses: ['server.example'], run: runOverSsh }],
  access: { commands: { app: { bin: '~/.local/bin/app' } } },
});
```

- `run` executes a `bash` script given on stdin and passes on its output. How it gets there, and which key
  it trusts, stays with the caller. StitchWire has no SSH client.
- `access` is what the application needs between the machines: commands, streams, prefixes of its own
  services and the files that declare them. A program may stand in `~/`, because the accounts differ.
- The outcome names each machine as connected, with its agent socket and agent process, or says in a code
  and a sentence why it is not. `connected` as a whole means that each one answered every other.

Every machine needs the installed program of the release ([installation](distribution.md)).

## Repeating and adding

Every call may be repeated as it is. A step finds what an earlier one left and goes on from there, so an
interrupted call needs no repair. A call that finds everything done changes no file and restarts nothing.

A further machine is added by the same call with one machine more in the list. The machine with the broker
and the one that holds the key of the fleet have to be in it. Rights are only added: what another
application was given stays.

## What is made

It is an ordinary fleet ([fleet bundle](fleet-bundle.md)), so every other command works on it.

| Part | Where | Why there |
| --- | --- | --- |
| Signing key, `connected-fleet.key` | the machine of the first call, and nowhere else | it decides who may do what |
| Broker, with its certificate and key | another machine of the first call, one with Linux if there is one | the first machine has just reached it, and a server does not sleep |
| Node token | each machine makes its own | only its digest leaves |

The broker listens on every interface, on port 8790 or the first free one of the nine after it. It
encrypts with a certificate it made itself, and each node keeps that one certificate in
`brokers[].certificate`. The node then trusts it alone: neither a public authority nor a name is asked.
The certificate has no end, because a date would only cut every machine off on one day.

## Steps

The caller's process decides who does what. Each machine does its own part with its own program,
`stitchwire connect --request -`, which reads one step on stdin and answers with one JSON line.

| Step | On | What it does |
| --- | --- | --- |
| `look` | all | says its version and whether it is free, in this fleet or somebody else's |
| `sign` | the machine with the key | makes the key, or the next edition with new machines and rights |
| `host` | the broker's machine | writes the certificate, its node and the broker, and starts both |
| `join` | the others | finds an address of the broker that shows the certificate, and writes the node |
| `admit` | the broker's machine | puts the digests of their tokens on the roster |
| `start` | the others | starts the agent and waits until it is connected |
| `check` | all | asks every other machine through the broker and back |

What travels between the machines is public: a signed manifest, a certificate and digests. The request goes
through stdin, so no list of processes shows it.

A program looks at its configuration every five seconds. A step waits until the agent and the broker
report the digest of the file as it is now, so a right that was just added works when the call returns.

## Whom it leaves alone

A machine of this fleet is recognised by the one key in `fleet.trust` with the id `connected`. Any other
configuration, one written by hand included, is refused before a file is written, and the other machines
of the call are connected without it.

| Code | Meaning |
| --- | --- |
| `foreign-fleet` | the machine belongs to another fleet or was set up by hand |
| `key-elsewhere` | the fleet was made on a machine that is not in the call or did not answer |
| `broker-machine-missing` | the broker stands on a machine that is not in the call or did not answer |
| `name-taken` | another machine is connected under this name, or this one has another name here |
| `not-installed` | no StitchWire there, or one without this operation |
| `broker-behind` | the machine runs a newer release than the broker |
| `broker-unreachable` | no address of the broker answers from there |
| `service-failed` | the agent or the broker did not start, in its own words |
| `machine-unavailable` | the caller's way to the machine broke or took longer than four minutes |
| `not-answered` | it runs, and one of the others did not answer it |
| `not-attempted` | another machine has to come first |
| `busy` | another change of its configuration goes on; repeat the call |
| `cancelled` | the caller stopped the call |
| `invalid-request` | the call itself is wrong, and no machine was asked |
| `failed` | anything else, in the words of that machine |

A machine that lost its configuration comes back under its name while no other one is connected as it.

## Limits

- A firewall in front of the broker is named and never opened.
- On macOS a command may not use the local network while the service may. When no address answers a Mac, it
  takes the first one and lets the service say whether the broker is there.
- With Macs alone the broker stands on one of them. While it sleeps, the others do not reach each other.
- When every address of the broker has changed, the call has to be repeated once.
- When the machine with the key is lost, the fleet works on, but no machine or right can be added to it.
