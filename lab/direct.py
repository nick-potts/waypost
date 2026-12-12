"""Measure verified direct commands, permission changes and returning peers on Linux."""

import asyncio as a, json, os, socket, statistics, subprocess, sys, tempfile, time
from pathlib import Path

post = Path(os.environ.get("POST", "target/debug/post")).resolve()
now = time.monotonic


def port():
    with socket.socket(type=socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(s.getsockname()[1])


def command(*args):
    return subprocess.check_output([post, *args], text=True).strip()


def cpu(ps):
    return (
        sum(
            sum(map(int, Path(f"/proc/{p.pid}/stat").read_text().split()[13:15]))
            for p in ps
            if p.returncode is None
        )
        * 1000
        / os.sysconf("SC_CLK_TCK")
    )


def traffic():
    return next(
        int(line.split()[9])
        for line in Path("/proc/net/dev").read_text().splitlines()
        if line.strip().startswith("lo:")
    )


async def until(check):
    async with a.timeout(12):
        while not check():
            await a.sleep(0.005)


async def run(root, n):
    machines = [root / f"m{i}" for i in range(n)]
    admin = root / "admin"
    hub = root / "hub"
    keys = {p: command("key", p) for p in machines + [admin, hub]}
    addresses = {p: port() for p in keys}

    def issue(members):
        return command(
            "invite",
            admin,
            *(
                x
                for p in members
                for x in (
                    p.name,
                    keys[p],
                    addresses[p],
                    "reader" if p == hub else "machine",
                )
            ),
        )

    first = issue(machines + [hub])
    for p in machines + [hub]:
        (p / "invite").write_text(first)
    procs = []
    servers = []

    def start(*args):
        p = subprocess.Popen([post, *args], stderr=subprocess.DEVNULL)
        procs.append(p)
        return p

    async def visit(p, entry):
        sock = p / "dial.sock"
        sock.unlink(missing_ok=True)
        proc = start("visit", p, entry.name)
        await until(lambda: sock.exists() or proc.poll() is not None)
        assert proc.poll() is None
        return proc

    async def ask(p, target):
        r, w = await a.open_unix_connection(p / "dial.sock")
        try:
            w.write((target.name + "\n").encode())
            status = await r.readline()
            if status != b"OK\n":
                return False
            payload = os.urandom(256)
            w.write(payload)
            got = await r.readexactly(257)
            assert got == (b"W" if p == admin else b"R") + payload
            return True
        finally:
            w.close()

    async def echo(r, w, tag):
        try:
            w.write(tag + await r.readexactly(256))
            await w.drain()
        finally:
            w.close()

    def kill(p):
        p.kill()
        p.wait()

    try:
        for m in machines:
            for name, tag in [("operator", b"W"), ("read", b"R")]:
                servers.append(
                    await a.start_unix_server(
                        lambda r, w, t=tag: echo(r, w, t), m / (name + ".sock")
                    )
                )
        t = now()
        nodes = [start("serve", m) for m in machines]
        cli = await visit(admin, machines[0])
        assert await ask(admin, machines[-1])
        joined = now() - t
        kill(nodes[0])
        assert await ask(admin, machines[-1])
        await visit(hub, machines[-1])
        assert await ask(hub, machines[-1])
        await a.sleep(0.3)
        idle = cpu(procs)
        await a.sleep(1)
        idle = cpu(procs) - idle
        rss = sum(
            int(Path(f"/proc/{p.pid}/statm").read_text().split()[1])
            for p in procs
            if p.returncode is None
        ) * os.sysconf("SC_PAGE_SIZE")
        before = traffic()
        active = cpu(procs)
        times = []
        for _ in range(50):
            t = now()
            assert await ask(admin, machines[-1])
            times.append((now() - t) * 1e3)
        wire = traffic() - before
        active = cpu(procs) - active
        assert wire >= len(times) * 513, wire
        kill(cli)
        issue(machines)
        await visit(admin, machines[-1])
        await until(
            lambda: all(
                json.loads((p / "invite").read_text())["directory"]["revision"] == 2
                for p in machines[1:]
            )
        )
        try:
            assert not await ask(hub, machines[-1])
        except (a.IncompleteReadError, ConnectionError):
            pass
        assert await ask(admin, machines[-1])
        t = now()
        start("serve", machines[0])
        await until(
            lambda: (
                json.loads((machines[0] / "invite").read_text())["directory"][
                    "revision"
                ]
                == 2
            )
        )
        assert await ask(admin, machines[0])
        print(
            json.dumps(
                dict(
                    machines=n,
                    start_first_ms=round(joined * 1000, 2),
                    return_ms=round((now() - t) * 1000, 2),
                    median_ms=round(statistics.median(times), 3),
                    max_ms=round(max(times), 3),
                    commands=len(times),
                    rss_bytes=rss,
                    tx_bytes=wire,
                    idle_cpu_ms=idle,
                    active_cpu_ms=active,
                )
            ),
            flush=True,
        )
    finally:
        for p in procs:
            if p.returncode is None:
                kill(p)
        for s in servers:
            s.close()


async def main():
    for _ in range(int(sys.argv[1])):
        for n in (2, 3, 10):
            with tempfile.TemporaryDirectory() as d:
                async with a.timeout(45):
                    await run(Path(d), n)


if __name__ == "__main__":
    a.run(main())
