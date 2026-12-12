# Reproduce the experiments

Run from the Waypost root on disposable Linux with Python 3.12, Rust 1.97,
Go 1.22 or later, SQLite bundled by Cargo, iproute2 and cloc 1.98.
The scale run uses sudo for private network namespaces. The 1,000-process
case needs at least 16 GiB of free memory plus headroom.

```sh
cargo test --locked
cargo build --locked --bins --examples
python3 lab/tutorial.py
python3 lab/model.py
python3 lab/network.py
cargo build --locked --release
bash lab/run.sh
bash lab/count.sh ../uncloud ../waypost-ployz
```

[The model](model.py) explores 515 states with two publications, two readers,
arbitrary delivery order, skipped values, delayed delivery and restart from
saved state. Failed loads and dropped messages leave a state unchanged.
Retirement must never leave either reader on an older backend. Letting a
reader sign before saving or accepting a stale receipt produces counterexamples.
The model assumes serial installation, honest readers and durable state.
It says nothing about draining, disk loss, continuing health or liveness.

[The process tests](network.py) stop the original publisher before a third
machine joins. They cover withdrawal, both receipt orders, a disconnected
receipt, owner and reader restart, supersession, scoped environments and
moving the CLI to a different entry. The Rust test checks signature forgery.
The two applications exercise real Caddy separately.

## Observations

[Raw final runs](final.jsonl) use independent release processes on one
24-core Linux VM. Each three-machine case has five runs, 50 changes per
run or 10 with netem. Values below are medians of run medians. Larger
networks each have one run, 30 and five changes respectively. Concurrent
builds and other host work add noise.

| Processes and topology | Observe ms | Both receipts ms | Local read ms | Join ms | Restart ms | Sum RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 automatic | 2.94 | 6.87 | 0.172 | 20.8 | 13.7 | 45.6 |
| 3 chain | 3.47 | 8.50 | 0.187 | 29.9 | 12.1 | 45.4 |
| 3 chain, 20 ms delay per hop | 45.78 | 92.47 | 0.311 | 121 | 93.6 | 45.4 |
| 100 automatic | 18.28 | 42.19 | 0.274 | 1089 | 22.8 | 1517 |
| 1,000 automatic | 98.89 | 253.50 | 3.646 | 2847 | 20.4 | 15392 |

The driver starts the clock before generating a 1 KiB value and calling
Publish. Both selected readers must fetch and compare it. Each immediately
calls Applied. The writer waits for both. These times exclude actual
application work. Read time includes a fresh socket, full JSON decode and
value comparison. Join covers process startup through one publication read
everywhere, with keys and addresses already prepared. Restart measures one
killed peer catching up to an update made while it was down.

The automatic three-node receipt medians ranged from 6.42 to 9.61 ms.
The chain took 7.37 to 10.26 ms, or 91.03 to 93.26 ms with delay. Netem
accounts for at least 80 ms on the four-hop round trip. Traffic doubled
from 245 KB per 50 changes on the chain to 489 KB with all pairs connected.
The automatic case used 0.19 CPU seconds per run. Idle CPU fell below
the two-second sample's tick resolution.

All 100 writers published independently and the driver checked all 10,000
copies in 3.41 s. At 1,000 processes it checked eight writers everywhere
in 2.39 s. The harness limits parallel client calls to 64 and validates each
writer in turn. These are upper bounds on convergence. The corresponding
receipt phases used 6.02 and 13.83 CPU seconds and sent 22.23 and 37.86 MB
on isolated loopback. Idle usage was 0.23 and 0.59 aggregate cores.
The counters include background traffic and omit driver CPU. Shared pages
appear repeatedly in summed RSS. Every node replicates both receipts even
though only the operator needs them. This is expensive at scale.

[Initially](results.jsonl) one passive member waited 4.31 seconds to
reconnect. [Balancing dial directions](balanced.jsonl) cut that to 12 ms
on three nodes. A two-node pair or explicit star can still hit that delay.
The initial 1,000-node attempt had a port collision. We isolated the network
and used fixed ports for that case. The large runs varied from 253 to
571 ms for receipts across iterations. Treat them as feasibility tests.

## How much code did we save?

[Counts](counts.txt) cover clean exports, including tests, experiments,
schemas, shell, Python, Dockerfiles, Makefiles, TOML and nonblank go.mod
lines. They exclude generated bindings, mocks, vendor code, prose and lockfiles.
Only changed Ployz paths enter the difference. Eight unrelated large files
timed out under cloc on a full Ployz export. Unchanged paths cancel exactly.

| Revision | Count |
| --- | ---: |
| Uncloud upstream e8f2e378 | 60,493 |
| First prototype 84d7827 | 57,143 |
| Second prototype 3845faf | 54,639 |
| Go prototype 534cf55 | 56,647 |
| Uncloud 2f833d01 | 56,757 |
| Ployz 9760cd28d2 to 0ac10d536b | +489 |
| Waypost including Go SDK and labs | +1,202 |
| Combined, relative to unchanged Ployz | 58,448 |

That saves 2,045 scoped lines versus upstream and adds 1,801 versus the
previous Go experiment. Deleted tests contribute. Production packaging,
migration, full permission enforcement and service management remain
unbuilt. These totals cannot establish feature-equivalent simplification.

The earlier Go prototype measured 2.44 ms observation and 5.01 ms receipts
on three peers. Its direct star had no transitive verification. The first
two prototypes lacked real replication. See Uncloud's test/waypost for
a paired Docker and Caddy comparison with real Corrosion. The original
image lab measured 16.27 MB per warm archive versus zero image payload
for Unregistry and 10 KB for a thin archive. The current CLI retains the
archive. No full upstream or Ployz CLI speedup has been established.
