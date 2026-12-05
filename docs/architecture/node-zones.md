# Node zones

One wire carries two kinds of machine. An **inner** node runs on a machine only the fleet's operator
can enter: inner nodes see the whole fleet, observe each other and call each other as the manifest
grants. An **outer** node runs on a machine other people can enter as well, such as a client's
server. It is connected and useful — it publishes its own topics and answers the calls inner nodes
are granted — but it learns nothing of the fleet and calls nobody.

The zone is a property of the machine, not a grant. It is stated once per member in the manifest and
enforced by the broker from its own roster, so a broker without a signed edition enforces it too.

## Where the zone is written

| Place | Field | Who writes it |
| --- | --- | --- |
| Manifest | `members.<node>.zone` (`inner` \| `outer`), required | the deployment |
| Broker roster | `nodes[].zone`, optional | the projection of the kept edition, or the deployment's roster tooling |
| Presence row (`nodes:list`, `/health`) | `zone`, `null` when the roster states none | the broker |

A broker roster entry without `zone` is served as inner and reported with `zone: null`, so a broker
configuration written before zones existed keeps working, and an operator can see which entries
still state nothing. A broker that keeps the signed edition rewrites each member's roster zone from
the manifest; an entry the manifest does not name keeps its own.

## What the manifest refuses

- an `outer` member with `copy: full` — the full manifest is the fleet's whole map;
- an access line whose `from` is an outer member, whatever it grants;
- an outer subscriber of a topic, or of a topic namespace, that another member produces.

The broker configuration refuses the same lines in its own tables — an outer node as a peer or
stream caller, as the caller of a command or service grant, or subscribing or publishing outside its
own topics — so a hand-written roster cannot grant what the manifest could not.

## What the broker does

| An outer node asks for | Broker answer |
| --- | --- |
| `nodes:list` | its own row only |
| presence of other nodes | nothing: presence goes only to inner nodes |
| a command call, a service call, a stream | refused, `policy`, with the reason naming the zone |
| a reachability probe of another node | denied, as a probe without the `peer` capability |
| a subscription to another node's topic | refused, `policy`, with the reason naming the zone |
| `fleet:publish` | refused with the reason; it never hands on an edition |
| `broker:health` | refused with the reason (see Broker health) |
| publishing its own topics, answering calls inner nodes make | as for any node |

A serving node's own `service:declare` grant whose caller is outer is refused, with the reason.

## Broker health

The broker's `/health` snapshot carries the roster, every topic and the fleet's machines: the whole
map. It goes in full only to a reader on the broker's own machine — a loopback peer of the listener
whose request carries no `X-Forwarded-For`, `Forwarded` or `X-Real-IP`. The proxy that terminates
TLS also connects from loopback, but it appends `X-Forwarded-For`, so anything it relays is not
local. A peer whose address the runtime does not report is not local either.

Every other reader is answered with the withheld view: `ok`, `withheld: true`, `brokerVersion`,
`fleet.latest` and `bundle.serial`. That is what a load balancer, an external probe and a node about
to enroll need — enrollment checks every broker's release and edition before it writes.

The whole snapshot elsewhere: an inner node asks over its own lane (`broker:health`), and an
application asks its local agent (`POST /broker-health { lane }`, the SDK's `brokerHealth`), which
asks over that lane with the agent's credential. An outer node is refused with the reason, over the
lane and through the door.

## Credentials

A node's credential can be taken back and can be tied to its machine.

- **Revocation.** `revokedTokenSha256s` in the broker configuration lists token digests the broker
  refuses whatever its roster says. `stitchwire config update broker <path>` with the `revoke`
  operation adds digests under the configuration lock. The broker reads the list at start.
- **Address binding.** A roster entry may carry `addresses`. A connection presenting that node's
  credential from any other address is refused at the handshake, and the refusal is journalled with
  the address it came from. Entries without `addresses` are not asked where they come from.

Where a connection comes from: a peer on another machine is its socket address, and nothing it
writes in a header is believed. A peer on the broker's own machine is the reverse proxy that
terminates TLS in front of it, and the connection is attributed to the right-most
`X-Forwarded-For` entry — the one that proxy appended. Every entry left of it was written by
whoever opened the connection. A local peer that forwarded nothing has no known origin and fails a
binding. When the runtime does not report a socket address, a broker listening on loopback treats
the peer as local; one listening elsewhere has no known origin. The proxy must append the peer
(`$proxy_add_x_forwarded_for` in nginx) rather than pass the client's header through.

A process on the broker's machine can write any `X-Forwarded-For`: binding protects against a
credential copied to another machine, not against the broker's own host.

## Limits

- The zone is what the deployment states. The wire does not inspect a machine; a deployment that
  keeps its own record of machines checks the manifest against it.
- An outer node is admitted under the same wire protocol window (`N` / `N-1`) as any other node and
  receives only the broker's point-to-point `broker:welcome` release/protocol frame (never roster
  presence); release verification still requires convergence onto the target fleet release.
- Revocation and roster changes take effect when the broker restarts; a connection already open
  under a revoked credential is closed by that restart.
