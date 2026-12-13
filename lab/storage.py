"""Measure small writes beside a large, stable topic on three real owners."""

import asyncio as a
import json
import statistics
import tempfile
import time
from pathlib import Path
from direct import command, port, post, until
from owners import rpc


def writes(processes):
    total = 0
    for p in processes:
        lines = Path(f"/proc/{p.pid}/io").read_text().splitlines()
        total += int(next(line.split()[1] for line in lines if line.startswith("write_bytes:")))
    return total


async def run(root):
    admin = root / "operator"
    hosts = [root / f"m{i}" for i in range(3)]
    keys = {h: command("key", h) for h in hosts + [admin]}
    addrs = {h: port() for h in hosts}
    invite = command("invite", admin, *(x for h in hosts for x in (h.name, keys[h], addrs[h], "machine")))
    processes = {}

    async def start(h):
        path = h / "node.sock"
        path.unlink(missing_ok=True)
        processes[h] = await a.create_subprocess_exec(post, "serve", h)
        await until(path.exists)

    async def stop(h):
        p = processes.pop(h)
        p.kill()
        await p.wait()

    async def confirmed(owner, name, value):
        begin = time.monotonic()
        c = await rpc(owner, "set", topic=name, key="", value=value)
        assert c["owner"] == owner.name and c["topic"] == name and c["value"] == value
        reads = [rpc(h, "next", owner=owner.name, topic=name, after=c["version"] - 1)
                 for h in hosts if h != owner]
        assert all(got == c for got in await a.gather(*reads))
        return 1000 * (time.monotonic() - begin)

    try:
        for h in hosts:
            (h / "invite").write_text(invite)
            await start(h)
        large = "x" * (1 << 20)
        await a.gather(*(confirmed(h, "inventory", large) for h in hosts))
        await a.gather(*(confirmed(h, "name", "initial") for h in hosts))
        before = writes(processes.values())
        times = []
        for i in range(12):
            times.extend(await a.gather(*(confirmed(h, "name", f"{h.name}-{i}") for h in hosts)))
        written = writes(processes.values()) - before

        for h in hosts:
            await stop(h)
        # With no peer running, validate every saved topic and our own sequence.
        for h in hosts:
            await start(h)
            for owner in hosts:
                for name, value, version in (("inventory", large, 1), ("name", f"{owner.name}-11", 14)):
                    got = await rpc(h, "get", owner=owner.name, topic=name, key="")
                    assert got == dict(topic=name, key="", owner=owner.name, value=value,
                                       version=version, deleted=False)
            await stop(h)
        print(json.dumps(dict(arm=post.name, writes=written, changes=len(times),
                              p50_ms=statistics.median(times), p95_ms=sorted(times)[-2])), flush=True)
    finally:
        for h in list(processes):
            await stop(h)


async def main():
    with tempfile.TemporaryDirectory() as d:
        async with a.timeout(45):
            await run(Path(d))


if __name__ == "__main__":
    a.run(main())
