"""Idle traffic and the cost of one directory edit for N joined machines. argv: n idle_seconds"""
import asyncio as a, json, sys, tempfile, time
from pathlib import Path

from direct import command, port, traffic, post, until

async def rpc(host, op, **args):
    r, w = await a.open_unix_connection(host / "node.sock")
    w.write(json.dumps(dict(op=op, **args)).encode() + b"\n")
    reply = json.loads(await r.readline()); w.close()
    return reply["result"]

async def main(n, secs):
    root = Path(tempfile.mkdtemp())
    hosts = [root / f"m{i}" for i in range(n)]
    admin = root / "admin"
    key = {h: command("key", h) for h in hosts + [admin]}
    addr = {h: port() for h in hosts}
    invite = command("invite", admin, *(x for h in hosts for x in (h.name, key[h], addr[h], "machine")))
    procs = []
    for h in hosts:
        (h / "invite").write_text(invite)
        procs.append(await a.create_subprocess_exec(post, "serve", h))
    for h in hosts:
        await until((h / "node.sock").exists)
    async def connected(h):
        peers = None
        while set(peers or []) != {p.name for p in hosts if p != h}:
            peers = await rpc(h, "peers", previous=peers)
    await a.wait_for(a.gather(*map(connected, hosts)), 20)
    await a.sleep(3)
    before = traffic()
    await a.sleep(secs)
    sent = traffic() - before
    # Admit one machine that never starts, then hand the edit to m0 by visiting.
    extra = root / "extra"
    command("admit", admin, "extra", command("key", extra), port(), "machine")
    before = traffic()
    visit = await a.create_subprocess_exec(post, "visit", admin, "m0", stdout=a.subprocess.PIPE, stdin=a.subprocess.PIPE)
    await visit.stdout.readline()
    visit.kill(); await visit.wait()
    begin = time.monotonic()
    async def learned(h):
        while len(await rpc(h, "directory", previous=None)) != n:
            await a.sleep(0.01)
    await a.wait_for(a.gather(*map(learned, hosts)), 20)
    spread = time.monotonic() - begin
    await a.sleep(5)
    edit = traffic() - before
    for p in procs: p.kill()
    print(json.dumps(dict(binary=str(post), machines=n, seconds=secs, idle_bytes=sent,
                          per_machine_bytes_per_s=sent / n / secs, edit_bytes=edit,
                          edit_spread_ms=spread * 1000)))

a.run(main(int(sys.argv[1]), int(sys.argv[2])))
