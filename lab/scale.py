"""Measure checked publication and receipts across a graph of real processes."""

import os, sys, time, json, statistics, concurrent.futures as cf
from pathlib import Path
from network import Lab

clock = time.monotonic


def elapsed(start):
    return round((clock() - start) * 1000, 3)


def stats(l):
    ticks = rss = 0
    for p in l.ps.values():
        fields = Path(f"/proc/{p.pid}/stat").read_text().split()
        ticks += int(fields[13]) + int(fields[14])
        rss += int(fields[23])
    return ticks / os.sysconf("SC_CLK_TCK"), rss * os.sysconf("SC_PAGE_SIZE") / 2**20


def sent():
    return int(
        next(
            line
            for line in Path("/proc/net/dev").read_text().splitlines()
            if "lo:" in line
        ).split()[9]
    )


def run(n, shape, writers, rounds):
    with Lab(n, shape) as l, cf.ThreadPoolExecutor(min(n, 64)) as pool:
        start = clock()
        list(pool.map(l.start, range(n)))

        def every(c):
            def check(i):
                assert (
                    l.call(
                        i,
                        "next",
                        timeout=90,
                        owner=c["owner"],
                        name=c["name"],
                        after=c["version"] - 1,
                    )
                    == c
                )

            list(pool.map(check, range(n)))

        every(l.call(0, "publish", name="seen", value="join"))
        join = elapsed(start)
        cpu, rss = stats(l)
        time.sleep(2)
        idle = stats(l)[0] - cpu

        def put(i):
            return l.call(i, "publish", name="seen", value=os.urandom(512).hex())

        start = clock()
        changes = list(pool.map(put, range(writers)))
        for c in changes:
            every(c)
        sync = elapsed(start)
        values = []
        reads = []
        waits = []
        cpustart = stats(l)[0]
        before = sent()
        for j in range(rounds):
            readers = [str(n // 2), str(n - 1)]
            start = clock()
            c = l.call(
                0, "publish", name="web", value=os.urandom(512).hex(), required=readers
            )

            def get(i):
                assert (
                    l.call(int(i), "next", timeout=60, owner="0", name="web", after=j)
                    == c
                )

            list(pool.map(get, readers))
            values.append(elapsed(start))
            list(pool.map(lambda i: l.call(int(i), "applied", change=c), readers))
            l.call(0, "wait", timeout=60, change=c)
            waits.append(elapsed(start))
            start = clock()
            assert l.call(n - 1, "snapshot", owner="0", name="web") == c
            reads.append(elapsed(start))
        cpu, rss = stats(l)
        traffic = sent() - before
        l.stop(n - 1)
        changed = put(0)
        start = clock()
        l.start(n - 1)
        assert (
            l.call(
                n - 1,
                "next",
                timeout=90,
                owner="0",
                name="seen",
                after=changed["version"] - 1,
            )
            == changed
        )
        print(
            json.dumps(
                dict(
                    n=n,
                    shape=shape,
                    writers=writers,
                    rounds=rounds,
                    join_ms=join,
                    converge_ms=sync,
                    observe_ms=statistics.median(values),
                    applied_ms=statistics.median(waits),
                    read_ms=statistics.median(reads),
                    tx_bytes=traffic,
                    cpu_s=round(cpu - cpustart, 3),
                    idle_cpu_s_per_s=round(idle / 2, 3),
                    rss_mib=round(rss, 1),
                    restart_ms=elapsed(start),
                )
            ),
            flush=True,
        )


if __name__ == "__main__":
    run(int(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))
