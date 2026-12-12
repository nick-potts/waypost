# What needs coordination?

A user chooses when to run a command. A host runs it and returns the result.
Docker knows whether a container is running. The host keeps its spec.
Readers need a recent picture and a reason to look again. Only the reader
knows whether it installed a change.

That leaves two kinds of communication.

1. Ask the owner directly for work or a fresh answer. Keep the applications'
   existing command and streaming transports for Docker, logs, cancellation
   and operator authorization. A lost reply means inspect again before retry.
2. Publish what happened. A reader can publish its own answer. A wait is a
   local test over these signed answers. There is no distributed job queue,
   deployment lock, leader, global version or separately stored expectation.

The network can lose either member of a pair and the survivor can still read,
publish and handle local commands. A destructive action requiring the missing
member's confirmation must wait. The operator can choose a different change.
Unreachability alone never removes a required reader.

## From publication to installation

[Node](src/replica/mod.rs) keeps the latest signed value per owner and topic.
A receipt occupies the reader's own slot and includes a digest of the full
change, including the version and reader list. Repeating the same payload
creates a fresh change. Old receipts cannot satisfy it. A superseded wait
fails. Simultaneous operators and automatic failover are outside this model.

A SQLite commit precedes notification. An in-memory map serves snapshots.
A watch subscribes before looking so it cannot miss a concurrent update.
The current change itself stores the expectation. Restart with the same key
and database. Never restore just one, clone a writer or reuse a retired key.
SQLite replaces old rows. Empty values preserve the version that prevents
stale replay. There is no event history or guarantee of erasing old bytes.

[Transport](src/replica/transport.rs) uses one Iroh endpoint per process. Neighbours
exchange version lists on connection, then send only newer whole values.
A bounded local queue wakes senders. A lagged sender reconnects and compares
again. A neighbour can relay a signed value while its owner is offline.
Verification uses the origin key. Forwarding grants no signing authority.

Omit `dial` to derive neighbours for each topic from sorted names. Up to six
members connect pairwise. Larger groups dial their successor and one member
about a square root of the group away. Results are combined across topics.
This is a fixed graph. Multiple failures can split it. A direct peer list
describes transport sessions, never workload health or global membership.

## Administration

Run `waypost init DIR` once per identity. It prints a public key. An operator
distributes matching directories of names, keys, addresses and topic grants.
Write `DIR/network.json` for each participant, changing the local name.

```json
{
  "name": "east",
  "members": {
    "cli": {"key":"CLI_PUBLIC_KEY","addr":"127.0.0.1:38001","topics":["prod.web"]},
    "east":{"key":"EAST_PUBLIC_KEY","addr":"127.0.0.1:38002","topics":["prod.web"]}
  },
  "writers":{"prod.web":"cli"}
}
```

Use `waypost serve DIR` for the Go socket at `DIR/node.sock` or open the
directory directly in Rust. Only one process can own the directory.
For a shared reader grant both prod.web and stage.web, with separate
operator keys. Ordinary topics allow each member to report its own value.
Pinned topics accept changes from the designated writer and receipts from
their readers. The operator decides which readers count. The library cannot
discover who serves a site or prove a reader told the truth.

Provisioning is manual. Update grants out of band and restart. A partitioned
peer retains its last grants and previously shared data. Freeze the reader
set through a cutover. Removing a reader while a change requires it can
invalidate the saved change on reopen. There is no instant revocation, online
key rotation, subnet allocator or shared certificate lock. Use distinct keys
per environment and globally distinct topic names. Metadata is provisioned
to every member in the file. Only payload replication is scoped.

## Complexity budget

Five application operations cover observations and confirmations. Two
diagnostics expose identity and direct peers. The protocol has two frame
shapes, an inventory and a signed record. The record distinguishes a value
from a receipt. A local key, a directory and one SQLite table persist.
Configuration requires a name and a member list with each member's
key/address/topic list. Writers and explicit dial lists are optional.

One accept loop, one reconnect loop per outgoing edge and a bidirectional
exchange per live connection run in the background. The Go service adds a
socket listener and one task per pending call. Uncloud still mirrors profiles
and inventories in its local store, with two senders, two subscriptions per
configured peer and one presence watcher. Hub retains a separate endpoint.

Callers handle five failure cases. Missing data, stale data, unavailable
targets, failed application and an uncertain result after cancellation.
They must inspect actual resources, select readers, serialize installation,
save and verify configuration, and decide whether to resume or replace work.
The service is experimental. Disk commits run synchronously. A failed
sidecar can stop Uncloud's controller. An inventory or signed frame above
4 MiB cannot travel. Addresses must be reachable directly. No relay or
automatic enrollment was tested.

## What we left out

A second gossip path duplicates the stream's wakeup and still needs repair.
The earlier Docs and Blobs experiment reconciled metadata before all content
was available. Keeping small values inline avoids a separate fetch lifecycle.
Large artifacts belong in a content store. Docker's own layer reuse won the
earlier warm image trial. A second blob cache would still need to coordinate
Docker import, authorization and garbage collection.

Uncloud retains WireGuard, gRPC and its local settings. Ployz keeps its
management proof and route compiler. Both experiments use the same Rust
receipt implementation. Ployz's dedicated reader serves one HTTP hostname.
Its default daemon still depends on Corrosion for other responsibilities.
Neither project has a complete migration or installation path.
