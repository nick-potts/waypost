# Does an owner need a local database?

Waypost only needs the latest value of each topic. I tried replacing the
SQLite table with an in-memory map backed by atomic file replacement.
The first variant wrote the whole map for one owner. The second wrote a
single topic, using the owner's public identity and a hash of the topic
as its filename. Both sync the file and containing directory. All three
implementations use the same endpoint, protocol and application API.

From a full checkout, run on Linux with Cargo, Python 3.12, jq, patch,
iproute2 and permission to create a private network namespace.

```sh
lab/storage/run.sh > /tmp/waypost-storage.jsonl
python3 lab/storage/table.py < /tmp/waypost-storage.jsonl
```

The runner builds [the original sources](https://github.com/nick-potts/waypost/blob/8875054ab870622037ea9bf47a463dfe95237e06/src/owners.rs) at
`8875054` and applies each patch separately. It tries all six orders.
These are medians over [six trials per arm](samples.jsonl) on a shared
Linux VM. Each trial starts new processes with empty storage.

## One changing field beside a stable inventory

Three machines each publish a 1 MiB inventory and a profile. In each
of 12 rounds every machine changes its profile. The driver requires
both remote processes to return the same value and sequence. It kills
every process and opens each alone to check all six saved values and
versions. All 18 trials passed.

| Local store | Linux write bytes | Median change | p95 change | Rust source delta |
|---|---:|---:|---:|---:|
| SQLite WAL | 1,327,104 | 5.28 ms | 11.07 ms | baseline |
| One file per owner | 113,688,576 | 28.77 ms | 41.97 ms | +11 |
| One file per topic | 442,368 | 7.94 ms | 10.89 ms | +17 |

Write bytes come from the three processes' `/proc/PID/io` counters during
the 36 changes. They depend on the filesystem and exclude initial
publication. The last column counts lines in `src/owners.rs`. Both file
variants remove rusqlite from the standalone helper.

## Concurrent writers

Each owner now changes a 1 KiB value every round. The driver decodes
the changes at all other owners. Local reads include a socket call and
JSON decoding. The runner kills one process, publishes ten more times
and measures restart through the last observed version.

| Store | Median through last reader at 2 / 3 / 10 machines, ms | 10-machine p95, ms | Local read, ms | Restart, ms | RSS, MB |
|---|---:|---:|---:|---:|---:|
| SQLite WAL | 3.17 / 6.07 / 25.03 | 77.39 | 0.373 | 130 | 177 |
| Owner files | 4.63 / 7.68 / 36.75 | 47.37 | 0.260 | 30 | 156 |
| Topic files | 4.96 / 8.23 / 41.31 | 68.66 | 0.293 | 27 | 158 |

The final four columns use ten machines. RSS sums all helpers. The
samples include logical file sizes while the processes are running,
including the SQLite WAL. They exclude directory metadata and allocated
block rounding. File stores kept every value in RAM. We did not test
large cold caches, power failure or recovery after a failed directory sync.

Keep the local SQLite table. It delivered lower median publication times
at each size, avoids a second in-memory index and uses less application
code. Topic files deserve another look for memory-constrained small hosts.
They had lower RSS, lower write volume and faster restart in this trial.
