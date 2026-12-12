"""Medians across six order-balanced runs. Input is the JSON lines from run.sh."""

from collections import defaultdict
import json
from statistics import median
import sys

groups = defaultdict(list)
for row in map(json.loads, sys.stdin):
    groups[row.get("machines", 0), row["arm"]].append(row)

assert len(groups) == 12 and all(len(rows) == 6 for rows in groups.values())
for (n, arm), rows in sorted(groups.items()):
    print(n, arm, " ".join(
        f"{k}={median(row[k] for row in rows):.3f}"
        for k in rows[0] if k not in ("machines", "arm", "directed_links")
    ))
