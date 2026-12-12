"""Explore two sequential replacements, two required readers and arbitrary delivery order."""

from collections import deque
from typing import NamedTuple


class Reader(NamedTuple):
    seen: int = 0
    live: int = 0
    saved: int = 0
    signed: int = 0
    received: int = 0


def steps(r, v, bug):
    # A missing delivery or failed install leaves the state unchanged.
    if r.seen < v:
        yield "observe", r._replace(seen=v)
    if r.live != r.seen:
        yield "install", r._replace(live=r.seen)
    if r.live == r.seen and r.saved < r.live:
        yield "save", r._replace(saved=r.live)
    if r.saved != r.live:
        yield "restart", r._replace(live=r.saved)
    if r.signed < r.live and (bug == "early" or r.saved == r.live):
        yield "sign", r._replace(signed=r.live)
    if r.signed > r.received:
        yield "deliver", r._replace(received=r.signed)


def check(bug=None):
    initial = (1, 0, Reader(), Reader())
    queue = deque([(initial, [])])
    seen = set()
    while queue:
        state, path = queue.popleft()
        if state in seen:
            continue
        seen.add(state)
        v, retired, a, b = state
        if min(a.live, b.live) < retired:
            return path
        ready = all(
            r.received == v or (bug == "stale" and r.received > 0) for r in (a, b)
        )
        if ready and retired < v:
            queue.append(((v, v, a, b), path + ["retire"]))
        if v < 2:
            queue.append(((v + 1, retired, a, b), path + ["publish"]))
        for i, r in enumerate((a, b)):
            for event, next_r in steps(r, v, bug):
                readers = [a, b]
                readers[i] = next_r
                queue.append(((v, retired, *readers), path + [f"{event} {i}"]))
    assert any(s[1] == 2 for s in seen)
    print(len(seen), "reachable states, no premature retirement")


assert check() is None
for bug in ["early", "stale"]:
    trace = check(bug)
    assert trace
    print(bug, "counterexample:", *trace)
