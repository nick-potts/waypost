"""One replacement, independent proxies, arbitrary interruption and lost replies."""

from collections import deque
from typing import NamedTuple


class Proxy(NamedTuple):
    live: bool = False
    saved: bool = False
    confirmed: bool = False


def transitions(p, early):
    if not p.live:
        yield "load", p._replace(live=True)
    if p.live and not p.saved:
        yield "save", p._replace(saved=True)
    if p.live and (p.saved or early):
        yield "reply", p._replace(confirmed=True)
    yield "restart", p._replace(live=p.saved)


def explore(fault=None):
    todo = deque([((False, False, Proxy(), Proxy()), [])])
    seen = set()
    while todo:
        state, path = todo.popleft()
        if state in seen:
            continue
        seen.add(state)
        ready, retired, *readers = state
        if retired and not all(p.live for p in readers):
            return path

        def step(action, *s):
            todo.append((s, path + [action]))

        # No delivery models disconnection, rejection and delayed work.
        step("ready", True, retired, *readers)
        step("new CLI", False, retired, *(p._replace(confirmed=False) for p in readers))
        if not ready:
            continue
        if all(r.confirmed for r in readers) or (
            fault == "one" and readers[0].confirmed
        ):
            step("retire", ready, True, *readers)
        for i, p in enumerate(readers):
            for action, new in transitions(p, fault == "early"):
                rs = readers.copy()
                rs[i] = new
                step(f"{i} {action}", ready, retired, *rs)
            if fault == "stale":
                rs = readers.copy()
                rs[i] = Proxy(False, False, p.confirmed)
                step(f"{i} delayed conflicting write", ready, retired, *rs)
    assert any(s[1] for s in seen)
    print(len(seen), "states, retirement reachable and safe")


assert explore() is None
for fault in ("early", "one", "stale"):
    trace = explore(fault)
    assert trace
    print(fault, *trace, sep=" -> ")
