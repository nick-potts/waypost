"""Run from the repository root. All addresses are loopback and keys disposable."""

import json, os, socket, subprocess, tempfile, time
from pathlib import Path


BIN = os.getenv("WAYPOST", "target/debug/waypost")


class Lab:
    def __init__(self, n, shape="line"):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.n = n
        self.ps = {}
        members = {}
        sockets = []
        for i in range(n):
            key = subprocess.check_output(
                [BIN, "init", self.root / str(i)], text=True
            ).strip()
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sockets.append(s)
            s.bind(("127.0.0.1", 18000 + i if n >= 1000 else 0))
            members[str(i)] = dict(
                key=key,
                addr="127.0.0.1:" + str(s.getsockname()[1]),
                topics=["seen", "web"],
            )
        self.members = members
        for i in range(n):
            links = [i - 1] if i else []
            if shape == "ring":
                links = [(i + 1) % n]
            if shape == "direct":
                links = list(range(i))
            if shape == "sparse":
                links = sorted({(i + 1) % n, (i + round(n**0.5)) % n} - {i})
            self.config(i, None if shape == "auto" else links)
        for s in sockets:
            s.close()

    def config(self, i, links):
        cfg = dict(name=str(i), members=self.members, writers={"web": "0"})
        if links is not None:
            cfg["dial"] = list(map(str, links))
        (self.root / str(i) / "network.json").write_text(json.dumps(cfg))

    def start(self, i):
        p = self.root / str(i)
        (p / "node.sock").unlink(missing_ok=True)
        self.ps[i] = subprocess.Popen([BIN, "serve", p])
        end = time.monotonic() + 10
        while not (p / "node.sock").exists():
            assert self.ps[i].poll() is None and time.monotonic() < end
            time.sleep(0.005)

    def stop(self, i):
        p = self.ps.pop(i)
        p.kill()
        p.wait()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        for p in self.ps.values():
            p.kill()
        for p in self.ps.values():
            p.wait()
        self.tmp.cleanup()

    def call(self, i, op, timeout=15, **data):
        with socket.socket(socket.AF_UNIX) as s:
            s.settimeout(timeout)
            s.connect(str(self.root / str(i) / "node.sock"))
            s.sendall(json.dumps(dict(op=op, **data)).encode() + b"\n")
            with s.makefile("rb") as f:
                r = json.loads(f.readline())
            if "error" in r:
                raise ValueError(r["error"])
            return r["result"]


def rejected(error, fn, *a, **kw):
    try:
        fn(*a, **kw)
    except error:
        return
    raise AssertionError("unexpected success")


def safety():
    with Lab(3) as l:
        call = l.call
        l.start(0)
        l.start(1)
        v = call(0, "publish", name="seen", value="old")
        assert call(1, "next", owner="0", name="seen", after=0) == v
        l.stop(0)
        l.start(2)
        assert call(2, "next", owner="0", name="seen", after=0) == v
        l.start(0)
        v = call(0, "publish", name="seen", value="")
        assert call(2, "next", owner="0", name="seen", after=1) == v

        def begin():
            return call(0, "publish", name="web", value="green", required=["1", "2"])

        a = begin()
        for i in (2, 1):
            assert call(i, "next", owner="0", name="web", after=0) == a
        call(2, "applied", change=a)
        rejected(TimeoutError, call, 0, "wait", timeout=0.12, change=a)
        l.stop(0)
        call(1, "applied", change=a)
        l.stop(1)
        l.start(0)
        l.start(1)
        assert call(0, "snapshot", owner="0", name="web") == a
        call(0, "wait", change=a)
        b = begin()
        for i in (1, 2):
            assert call(i, "next", owner="0", name="web", after=1) == b
            rejected(ValueError, call, i, "applied", change=a)
            rejected(TimeoutError, call, 0, "wait", timeout=0.08, change=b)
            call(i, "applied", change=b)
        call(0, "wait", change=b)
        abandoned = begin()
        replacement = begin()
        rejected(ValueError, call, 0, "wait", change=abandoned)
        for i in (1, 2):
            assert (
                call(i, "next", owner="0", name="web", after=abandoned["version"])
                == replacement
            )
            rejected(ValueError, call, i, "applied", change=abandoned)
            call(i, "applied", change=replacement)
        call(0, "wait", change=replacement)
        print(
            "relay, withdrawal, restart, stale receipt and both receipt orders passed"
        )


def scopes():
    with Lab(3) as l:
        l.members["0"]["topics"] = ["prod", "private"]
        l.members["1"]["topics"] = ["prod", "stage"]
        l.members["2"]["topics"] = ["stage"]
        for i in range(3):
            l.config(i, [i - 1] if i else [])
            l.start(i)
        for i, name in [(0, "prod"), (2, "stage")]:
            c = l.call(i, "publish", name=name, value="ok")
            assert l.call(1, "next", owner=str(i), name=name, after=0) == c
            rejected(ValueError, l.call, 2 - i, "publish", name=name, value="forbidden")
        l.call(0, "publish", name="private", value="hidden")
        rejected(ValueError, l.call, 1, "snapshot", owner="0", name="private")
        print("scoped readers passed")


def operator():
    with Lab(4) as l:
        # The operator keeps its key and version history locally. Only the entry changes.
        for i, links in enumerate(([1], [], [1], [2])):
            l.config(i, links)
            l.start(i)

        def begin(i):
            return l.call(i, "publish", name="web", value="next", required=["2", "3"])

        rejected(ValueError, begin, 1)
        c = begin(0)
        assert l.call(3, "next", owner="0", name="web", after=0) == c
        l.stop(0)
        for i in (2, 3):
            l.call(i, "applied", change=c)
        l.config(0, [3])
        l.start(0)
        l.call(0, "wait", change=c)
        rejected(ValueError, begin, 3)
        rejected(ValueError, l.call, 1, "publish", name="web", value="forged")
        print("operator recovered through a different entry")


if __name__ == "__main__":
    safety()
    scopes()
    operator()
