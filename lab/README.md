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
