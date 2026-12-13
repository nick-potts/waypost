# A directory and an open stream

The caller chooses a machine. The machine owns the answer. The only fact
all participants must agree on eventually is which keys the administrator
admitted. Every visit uses a signed directory and a key. Machines also store
a SQLite cache of the latest entry per owner, topic and key.

## What crossed the boundary

One administrator key signs complete lists in sequence. A name resolves
to a key, a direct address and one of two roles. The key on the authenticated
connection determines the local socket. New streams recheck membership.
The CLI pins the administrator and visits an entry. It reuses that
connection and lazily opens at most one cached link per other destination.
Losing the entry affects only calls to that machine after introduction.
The client opens a fresh link on a later call once Iroh notices a closure.
There is no replay of failed work.

The [Rust implementation](src/direct.rs) uses one ALPN. A stream begins
with one byte for directory exchange or application traffic, or an owner subscription. Application streams
carry arbitrary bytes under QUIC flow control. A directory request can
carry a newer signed list. The recipient returns its current list after
checking membership. A higher revision prevents replay of a removed
grant. It orders membership edits only. Keep the signing key and latest
list together. Rolling both back or using two administrative copies breaks
that assumption.

A machine can also open a direct stream on an existing owner link.
Both local endpoints prepend the peer identity from their own signed
directory to the byte stream. The receiving app listens on `peer.sock`.
A directory edit closes these streams even if a different member
changed. This keeps the authorization check at stream setup. Ordinary
visitor streams can outlive a directory edit.

## Owner replication

[Membership](src/owners/mod.rs) passes new and changed peers to
[replication](src/owners/replication/mod.rs). The
[connection handler](src/owners/connections.rs) routes incoming owner
subscriptions there too. The [full mesh](src/owners/replication/mesh.rs)
decides when to dial, retry, and exchange changes. An application stream
reuses a link once the owner signals that it has caught up.

The [store](src/owners/store.rs) tracks two orders. Each authenticated
owner sends entries in increasing version order, so the highest stored
version for that owner is a safe resume point. A separate local arrival
counter lets a watcher follow changes across owners with one cursor.

One task follows each remote owner. It exchanges directories on
connection and resumes after the last stored sequence. Admitting or
removing one machine starts or stops only that machine's task, so an
edit never redials the network. A directory edit travels over the owner
links already open, in either direction. Each side first sends its
revision, and only a side that is behind receives the signed list.
This reaches connected members even when only reader permissions change.
A machine that cannot be reached is redialled with backoff up to 30 seconds.
Embedded hosts may supply their own membership
via `Node::attach` and `set_peers`. Register the handler on the existing
endpoint alongside the application's protocols. Use `Node::bind` if
Waypost should manage an endpoint on its own. Both paths use the
same owner handler and omit directory exchange and the local application
listener. Owner connections ping every 5 seconds and drop a silent owner after 15
seconds. Every machine holds a link to every other, so this interval sets
the idle traffic. An attached endpoint keeps its own policy for
unrelated application protocols. A partition delays removal. Machines need a direct path or the optional relay.
Public NAT traversal, key rotation and initial key exchange remain untested.

[Go](go/dial.go) owns a temporary Rust child during a visit. The child's
first line hands back its private socket path and verified directory.
The caller sends a destination line per connection and reads the status
before switching to raw bytes. Closing the parent pipe ends the child.
A separate socket for each visit lets a watch outlive an inspection
without a lock or daemon. Keep each key directory private.

This costs a binary, local copying and a process. An in-process bridge
kept socket copying, added cgo and a target-specific archive, and won
only two of six paired first-reply trials. A native Linux kit has run on
disposable machines. Cross-compilation and upgrades remain untested.

## Which state survives?

A direct call answers a live question or fails. A subscription asks once
for the current value and follows that same stream. A reconnect starts with
the current value again. Each publisher serves only its own view. The
example reader can see everything on the selected read socket. Give each
environment its own administrator and identities. The same read key can
appear in both. The example uses two visits and a dedicated public
projection in each. It does not filter fields on behalf of applications.

A Hub can keep the last value with its own timestamp, follow changes and
inspect a machine using that same connection. Presence is advisory.
The examples exercise live inspection and watches. They do not implement
a persistent offline Hub cache or outbound-only reverse dialing.

Only an owner can say it finished applying a change. Use the actual reply
from the responsible service. If the reply goes missing, inspect and
repeat the same idempotent request. A watch is sufficient for an ongoing
condition. Receipt replication and transitive recovery were removed.
A disconnected reader can see its own cached copy. It cannot supply
another reader on the owner's behalf. A machine authenticates each
publisher directly. Persist the key and database together. Losing only
the database can strand readers ahead of the restored publisher.
Use fresh names and keys after a loss. Each entry is one replaceable value up to 4 MiB
including framing JSON. A deletion keeps its version so readers learn of it.
Every machine member receives all machine topics. Expose selected views
to a reader through the read socket.

See [owner measurements](lab/README.md) for costs and scope.

[The direct model](lab/outcomes.py) explores 30 states for one replacement
and two required readers. Failed delivery and rejected application can
leave state unchanged. A CLI restart loses every reply. A proxy restart
reloads its saved state. The model finds counterexamples for an early
reply, one missing reply and a conflicting delayed write. The safe case
assumes all retries target the same replacement and nobody else rewrites
a proxy. Do not start a different replacement while a previous command
could still apply a conflicting route. No generation or lease protects
that case. The model says nothing about future health or drain time.

## What Iroh removes

- [Connections](https://docs.rs/iroh/1.2.0/iroh/endpoint/struct.Connection.html)
  supply authenticated identity, concurrent streams, datagrams and path
  events. A datagram cannot establish application success. Streaming logs,
  sending content and calling a service all use the same byte stream here.
  The Minimal preset starts without public relays or discovery. A signed
  optional URL enables Iroh's own relay. [The lab](lab/README.md#an-optional-relay)
  blocks UDP. It leaves public NAT traversal, in-flight migration and
  relay availability outside the claim. An embedded endpoint keeps its
  application's transport settings.
- [Tickets](https://docs.rs/iroh-tickets/latest/iroh_tickets/endpoint/struct.EndpointTicket.html)
  describe contact information. They do not grant administrative authority.
  A signed roster binds names, permissions and removal to one issuer.
  [irpc](https://github.com/n0-computer/irpc) offers typed Rust requests
  and delegation examples. Our Go client already speaks HTTP and gRPC.
  Another schema would need an adapter there.
- [Gossip](https://github.com/n0-computer/iroh-gossip) offers topic
  broadcast. It would still need a snapshot source after a missed message.
  [Docs](https://github.com/n0-computer/iroh-docs) reconciles entries and
  [Blobs](https://github.com/n0-computer/iroh-blobs) verifies ranges.
  The separate Uncloud experiments found metadata without content and
  successful partial layer recovery. They did not demonstrate that a
  second content store pays for itself. Protocol handlers can share an
  endpoint. Different negotiated ALPNs require distinct connections.

## What the timer measured

[Raw samples](lab/direct) cover five alternating runs of each variant
with 2, 3 and 10 machines. Each run verifies a 256-byte random request
and 257-byte reply 50 times after killing the entry. Two more Rust
processes act as operator and reader. Python provides the echo application.
The visitor stays up for all 50 commands. These debug builds measure the
cost of one protocol decision. They do not predict production throughput.

On three machines, adding a separate remote stream-open response took
44.14 ms per request (43.72 to 44.92 across five run medians) with 10 ms
of delay each way and 0.1% packet loss. Sending immediately took 22.67 ms
(22.23 to 23.90). The difference tracks the extra round trip. On loopback
the same medians were 2.16 and 1.47 ms. A failed open can now show up as
EOF on the first read. Require a complete application reply.

The delayed three-machine direct runs took a median 225 ms from launch
through first command and 199 ms for a returning process to learn a removal
and answer. Fifty calls sent 47,648 loopback bytes at the median. Combined
RSS was 111.6 MB, counting shared pages repeatedly. CPU was 190 ms per 50
calls. Idle CPU fell below the tick resolution over one second. Ten nodes
used 319 MB and 60 ms of idle CPU. Results include endpoint setup traffic
that overlaps the sample. Counters come from the isolated network's
/proc/net/dev. The original host sysfs counters undercounted payload,
so we discarded them. Disk, path changes and actual live link counts
were not instrumented. The older 100 and 1,000 process results apply
only to the earlier replica at 19bcc8c.

To repeat, build commit 6392717 in a separate clone and save its post
binary. Build 91ef42e in the main clone with cargo build --locked --bin post.
Run the current [lab/direct.sh](lab/direct.sh) with the saved binary as
its argument and 91ef42e at target/debug/post. Use Linux with sudo,
iproute2, Python 3 and a private network namespace per sample.

## Visitors with a separate client key

An embedded application can use [waypost-readers](readers/src/lib.rs) on its
own protocol. It depends only on Iroh and Tokio. The full crate exports
the same API as `waypost::readers`. Each client process opens a fresh Iroh endpoint. Its first
stream proves that the client holds a signing key. Both ends bind that
proof to the connection and the application's protocol label.

The host supplies the approved records of this server through a watch
receiver. It can verify a device approval with a passkey before writing
that record. Reader access never enrolls a machine or opens owner
replication. The host chooses the fields the visitor may see.

Run the read and its writes to the stream inside `Visitor::read`. When a
grant changes, expires or loses its policy owner, Waypost drops that
future. Give each approval a distinct identity. Use the same monotonic
deadline for every lookup of a temporary grant. A read must yield and
must not start detached work that can outlive the visit.

## Reading a single owner

`Node::view` returns the values this machine currently holds for one
owner and topic. Keep its version and pass it back on the next read.
A change on any topic of that owner can advance the version. Reset it
when an owner changes keys. Separate entries can arrive separately.
An application that needs an entire batch must verify its contents
before acting on it.

## Publishing from an embedded SQLite database

A host that already owns a SQLite catalog can pass a connection to
`Node::attach_database`. Reserve `entries`, `by_topic` and `by_owner`
for Waypost. Call `Node::publish` to read the application tables, validate
the last publication and write a local receipt. The receipt and the owner
edits commit in one transaction. A refused entry rolls them all back.
The callback runs under the writer lock. Keep it short and avoid I/O or
calls back into the node. Only the returned topic entries reach peers.

This replaces the local journal between two independent stores. It does
not provide an atomic remote snapshot, safe recovery from rolling the whole
database back, or a mechanism to share one database between several nodes.
