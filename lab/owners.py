"""Start independent hosts via a chain of real invitations. No application simulation."""

import asyncio as a, json, os, sys, tempfile, time, statistics, math
from pathlib import Path
from direct import command, port, cpu, traffic, post, until


async def rpc(host, op, **args):
    r, w = await a.open_unix_connection(host / "node.sock", limit=8 << 20)
    try:
        w.write(json.dumps(dict(op=op, **args)).encode() + b"\n")
        reply = json.loads(await r.readline())
        assert "error" not in reply, reply
        return reply["result"]
    finally:
        w.close()


async def run(root, n):
    hosts = [root / f"m{i}" for i in range(n)]
    admin = root / "admin"
    key = {h: command("key", h) for h in hosts + [admin]}
    addr = {h: port() for h in hosts}
    invite = command(
        "invite",
        admin,
        *(x for h in hosts for x in (h.name, key[h], addr[h], "machine")),
    )
    (hosts[0] / "invite").write_text(invite)
    procs = {}

    async def start(h):
        path = h / "node.sock"
        path.unlink(missing_ok=True)
        procs[h] = await a.create_subprocess_exec(post, "serve", h)
        await until(path.exists)

    async def connected(h):
        peers = None
        while True:
            peers = await rpc(h, "peers", previous=peers)
            if set(peers) == {p.name for p in hosts if p != h}:
                return

    async def stop(h):
        p = procs.pop(h)
        p.kill()
        await p.wait()

    try:
        begin = time.monotonic()
        for i, h in enumerate(hosts):
            if i:
                entry = hosts[i - 1]
                command("join", h, key[admin], key[entry], addr[entry])
            await start(h)
        await a.wait_for(a.gather(*map(connected, hosts)), 10)
        joined = time.monotonic() - begin
        times = []
        now = time.monotonic

        async def write(h, i):
            t = now()
            value = json.dumps([h.name, i, "x" * 1024])
            c = await rpc(h, "set", topic="state", key="", value=value)
            reads = [
                rpc(p, "next", owner=h.name, topic="state", after=c["version"] - 1)
                for p in hosts
                if p != h
            ]
            for observed in await a.gather(*reads):
                assert observed == c
            times.append((now() - t) * 1000)

        cursors = {}

        async def batched(i):
            # One subscription per reader, as used in Uncloud. Time each
            # writer through validation by its last reader, as above.
            started = {}
            finished = {}

            async def publish(h):
                started[h.name] = now()
                return await rpc(h, "set", topic="state", key="", value=json.dumps([h.name, i, "x" * 1024]))

            async def observe(h):
                pending = {p.name for p in hosts if p != h}
                seen = cursors.get(h.name, {})
                while pending:
                    update = await rpc(h, "changes", topic="state", **seen)
                    assert set(update["members"]) == {p.name for p in hosts}
                    for c in update["changes"]:
                        owner = c["owner"]
                        if owner == h.name:
                            continue
                        pending.remove(owner)
                        assert c == dict(owner=owner, topic="state", key="", version=i + 1,
                                         value=json.dumps([owner, i, "x" * 1024]), deleted=False)
                        finished[owner] = now()
                    seen = dict(cursor=update["cursor"], members=update["members"])
                cursors[h.name] = seen

            writes, _ = await a.gather(a.gather(*map(publish, hosts)), a.gather(*map(observe, hosts)))
            for h, c in zip(hosts, writes):
                assert c["owner"] == h.name and c["version"] == i + 1
                times.append((finished[h.name] - started[h.name]) * 1000)

        async def roundtrip(i):
            if os.environ.get("BATCH_READS"):
                await batched(i)
            else:
                await a.gather(*(write(h, i) for h in hosts))

        await roundtrip(0)
        times.clear()
        before = traffic()
        active = cpu(procs.values())
        for i in range(1, 11):
            await roundtrip(i)
        active = cpu(procs.values()) - active
        wire = traffic() - before
        rss = sum(
            int(Path(f"/proc/{p.pid}/statm").read_text().split()[1])
            for p in procs.values()
        ) * os.sysconf("SC_PAGE_SIZE")
        idle = cpu(procs.values())
        await a.sleep(1)
        idle = cpu(procs.values()) - idle
        disk = sum(f.stat().st_size for h in hosts for f in h.rglob("*") if f.is_file())
        h = hosts[-1]
        reads = []
        for _ in range(100):
            t = now()
            c = await rpc(h, "get", owner=hosts[0].name, topic="state", key="")
            assert json.loads(c["value"]) == [hosts[0].name, 10, "x" * 1024]
            reads.append((now() - t) * 1000)
        await stop(h)
        last = None
        for i in range(10):
            last = await rpc(hosts[0], "set", topic="state", key="", value=str(i))
        assert await rpc(hosts[0], "get", owner=h.name, topic="state", key="")
        t = now()
        await start(h)
        restored = await rpc(
            h, "next", owner=hosts[0].name, topic="state", after=last["version"] - 1
        )
        assert restored == last and await rpc(h, "get", owner=h.name, topic="state", key="")
        print(
            json.dumps(
                dict(
                    machines=n,
                    join_ms=joined * 1000,
                    all_p50_ms=statistics.median(times),
                    all_p95_ms=sorted(times)[math.ceil(0.95 * len(times)) - 1],
                    decoded_p50_ms=statistics.median(reads),
                    recovery_ms=(now() - t) * 1000,
                    active_cpu_ms=active,
                    idle_cpu_ms=idle,
                    rss_bytes=rss,
                    disk_bytes=disk,
                    tx_bytes=wire,
                    directed_links=n * (n - 1),
                )
            ),
            flush=True,
        )
    finally:
        for h in list(procs):
            await stop(h)


async def main():
    for n in map(int, sys.argv[1:]):
        with tempfile.TemporaryDirectory() as d:
            async with a.timeout(45):
                await run(Path(d), n)


if __name__ == "__main__":
    a.run(main())
