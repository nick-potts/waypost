# What do owners cost?

On Linux with Python 3.12 and iproute2, run these from the root.

```sh
cargo build --release --locked --bin post
sudo unshare -n sh -ec '
 ip link set lo up
 exec runuser -u "$1" -- env POST=target/release/post python3 lab/owners.py 2 3 10 2 3 10 2 3 10 2 3 10 2 3 10
' sh "$(id -un)"
lab/compare.sh /tmp/waypost-results
```

[Five runs per size](owners.jsonl) used separate processes in an isolated
network namespace. The hosts joined through their immediate predecessor.
Each machine wrote a different 1 KiB value concurrently for ten rounds.
Every other machine had to read and decode that exact value before the
round ended. The table gives medians across the five runs.

| Machines | Join all, ms | All observed p50 / p95, ms | Local read, ms | Restart, ms | RSS, MB | Sent, KB |
|---|---:|---:|---:|---:|---:|---:|
| 2 | 1029 | 4.12 / 7.96 | 0.316 | 18.2 | 33 | 24 |
| 3 | 1060 | 7.44 / 12.78 | 0.335 | 15.4 | 50 | 72 |
| 10 | 1336 | 39.87 / 57.59 | 0.463 | 32.4 | 179 | 1097 |

Publication includes the driver's encoding, local socket, persistence,
transfer, all peer reads and scheduling. Local reads include 100 separate
Unix connections and application JSON decoding. The driver kills the last
machine, overwrites a value ten times on a survivor and restarts the killed
process. Recovery measures launch through seeing the latest value and its
own prior state. It excludes the outage. This does not measure total
convergence or detection time for a silent partition.

Traffic counts all loopback TX bytes over ten rounds. RSS double counts
shared pages. Disk includes WAL files. Directed links count the peers
reported caught up at startup. They are not a QUIC connection counter.
Idle CPU medians fell below tick resolution over one second. Active CPU
medians were 30, 50 and 440 ms for the Rust processes. The ten-machine
result missed the 50 ms tail target. The all-to-all design requires 90
directed subscriptions at ten members, 9,900 at 100 and 999,000 at 1,000.
Do not extrapolate the old sparse replica scale results to this design.

The comparison script alternates old direct streams at 19bcc8c and current
streams with owners enabled. Each test includes a disconnected entry,
a visitor, a reader, reader revocation and reconnection. These commands
run against a byte echo service. Neither variant deploys an application.
The old replica labs, scripts and results are archived at 19bcc8c.

## Who should reconnect?

The table above describes the two outbound feeds at 26a43e0. Three
alternatives exchange cursors on the same bidirectional stream. The lower
endpoint ID dials first. Both ends can publish on the resulting stream.
Two dials can overlap. A conditional SQLite upsert prevents an older value
from replacing a newer one. This assumes a durable owner identity and
counter. Restoring an old database with the same key can break that assumption.

| Ten processes, five trials each | Median join all | Median round p95 | Median restart | Worst restart |
|---|---:|---:|---:|---:|
| [Only lower ID dials](single-owners.jsonl), 1c44be3 | 1285 ms | 77.1 ms | 5274 ms | 5523 ms |
| [Other side can dial after 100 ms](backup-owners.jsonl), d09183f | 411 ms | 43.7 ms | 30 ms | 125 ms |
| [Other side waits 1500 ms](wp-delay-owners.jsonl) | 1436 ms | 88.3 ms | 1526 ms | 1613 ms |

With only one dialer the surviving process can still think the dead
connection is live. A restarted peer needs to be able to initiate.
Keep the short delay for small private networks. At two and three
processes its median join was 151 and 174 ms. The decoded read medians
were 0.339, 0.263 and 0.306 ms at two, three and ten. Ten processes
consumed 174 MB RSS and a median 160 ms of CPU during a one-second idle
window. That last result misses the idle goal. This is a startup window,
not a long-term power measurement.

At 250 ms RTT and 0.1% packet loss, the [alternating runs](commands.jsonl)
at ten machines sent 47,577 bytes for 50 warm calls using streams alone
and 1,180,792 with the two outbound feeds. Median warm latency was 253 ms
in both. The entry was killed before the measurement, so this counts
background reconnects and all other loopback traffic. With the
[short delay](wp-backup-ten.jsonl) it still took 1,167,567 bytes. The
[long delay](wp-delay-ten.jsonl) reduced that to 334,475 bytes at the
cost of slow recovery. These last two series were separate runs under
shared CPU and disk load. They do not prove a general speedup.

To repeat the delay experiment, change the initial backup sleep in
src/owners.rs at d09183f from 100 to 1500 ms and rebuild release. Run
the writer test above. For the last two command series use direct.py
with the size loop limited to ten, argument 5 and the compare.sh netem
settings with delay 125 ms on loopback. compare.sh uses the checkout's
current code as its second variant. Use 26a43e0 for the older feed.

## If a peer already connected while we were dialing

At 96007e6 the outgoing dial checks whether the peer has already caught
up on an incoming connection. It can skip opening another subscription.
This does not guarantee one connection per pair. Closing the other
stream unilaterally at f79e84c caused a ten-host join timeout. Delaying
the backup on first contact at 45dfcde still left many duplicates.

[Five release runs](dial-check.jsonl) used the same owner workload as
above. Ten processes took a median 403 ms to join. Median publication
p95 was 37.5 ms, decoded reads 0.286 ms, recovery 26.5 ms and the slowest
recovery 131 ms. Three-process median recovery rose from 15 to 116 ms.
Which side restarts affects the backup delay. Ten-host traffic remained
about 1.16 MB. Fewer open connections did not halve traffic.

## One hundred concurrent owners

Run `lab/scale.sh` and `BATCH_READS=1 lab/scale.sh` five times each.
Both use 100 independent release processes, a private Linux namespace,
100 fixed loopback ports and the owners.py deadlines. The first attempt
exhausted the driver's file descriptors. The script raises the soft limit
to handle 9,900 simultaneous Unix reads. The second version follows one
changes stream per reader using the same API as Uncloud. Each reader
checks the owner, version and value it received for all other owners.
Neither version times a cached pointer. A single Python driver decodes
the replies, so the results include its scheduling and parsing cost.

| Median of five runs | [Individual reads](hundred.jsonl) | [Batched watches](hundred-batch.jsonl) |
|---|---:|---:|
| Chain of joins to all caught up | 11.69 s | 18.92 s |
| Publish to last reader p95 | 2.171 s | 1.125 s |
| Decoded local read p50 | 0.225 ms | 0.311 ms |
| Restart to first recovered value | 270 ms | 389 ms |
| Aggregate RSS | 3.37 GB | 3.37 GB |
| Aggregate disk | 434 MB | 434 MB |
| Active CPU across processes | 56.25 s | 53.12 s |
| CPU in first idle second | 900 ms | 30 ms |
| Loopback transmit | 141.9 MB | 146.2 MB |

Each of ten measured rounds sends a 1 KiB value from each owner.
That means about 101 MB of application data across 99,000 deliveries,
before envelopes, encryption, acknowledgements and unrelated traffic.
CPU excludes the driver. RSS includes shared pages per process. Links
in the data are the required directed subscriptions, not measured QUIC
connections. A one-second idle sample includes outstanding traffic.

These runs used 413b121 with lab changes only. Other builds ran on the
same host. These are consecutive groups, not alternating pairs. Even
join time differed before the first read. This suggests testing batched
reads first, but the difference cannot be attributed entirely to the API.
A thousand hosts require 999,000 directed subscriptions. We stopped at
100 because this design already misses the 50 ms all-reader target here.

## An optional relay

Use a disposable Linux network namespace. The script starts a stock
Iroh development relay on loopback with no external interfaces, then
blocks every UDP packet. This tests a missing path. It does not imitate
every NAT, prove migration of a particular connection or test a public
relay. The development server speaks plain HTTP. Keep it isolated.

```sh
cargo build --locked --bin post
cargo install --locked --debug --features server --version '=1.2.0' iroh-relay
IROH_RELAY="$(command -v iroh-relay)" lab/relay.sh
```

With only the direct address the first join timed out. Giving Iroh one
relay URL allowed all independent writers on two and three machines to
reach every reader, recover after a crash and keep their last values.
The two, three and ten machine command runs each completed 50 calls
after losing their entry. The existing identity, directory signature,
stream protocol and application handlers stayed the same. An independent
three-host deployment supplied the hint only at network creation.

A three-second visit deadline cut off the first command twice while
the server was still registering at the relay. The visit now uses the
transport timeout. This can delay fallback when an entry is down. The
owner subscriptions still retry independently. A one-way UDP block
also failed on startup in a separate application test. We have no
evidence that a relay can repair an arbitrary partial path.

[Local persistence comparison](storage/README.md) runs the same concurrent
owners against SQLite, one file per owner and one file per topic. It also
checks every saved value after killing every process.

## What an idle mesh and one edit cost

[lab/mesh.py](mesh.py) starts ten machines from one invitation and waits
until every pair is caught up. It counts loopback bytes over 20 idle
seconds. It then admits an eleventh machine that never starts, hands
the edit to one member by visiting it, and counts all bytes from the
visit until five seconds after every member lists the newcomer. That
window includes the visit itself and the dials toward the absent machine.

```sh
cargo build --release --locked --bin post
sudo unshare -n sh -ec '
 ip link set lo up
 exec runuser -u "$1" -- env POST=target/release/post python3 lab/mesh.py 10 20
' sh "$(id -un)"
```

[Three alternating pairs](mesh.jsonl) compare 1cea8f2 with this change.

| Ten machines, median of three | 1cea8f2 | Incremental peers |
|---|---:|---:|
| Idle, bytes per machine per second | 303 | 123 |
| One admission, all loopback bytes | 3.56 MB | 0.20 MB |

The idle drop follows the keepalive interval, which went from 2 to 5
seconds. Idle traffic still grows with the number of links. At 1cea8f2
every edit restarted all 90 owner subscriptions and opened another 90
connections to push the directory. Now only the newcomer's task starts,
and the directory moves over existing links after a revision check.
The propagation time in the samples starts after the visit returns, so
it is not a measure of spread.
