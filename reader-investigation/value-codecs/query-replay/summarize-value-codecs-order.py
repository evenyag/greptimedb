"""Summarize the paired GreptimeDB query runs in both execution orders."""
import json
import math
import statistics
from pathlib import Path

base = "merge-disjoint-indexed-value-codecs"
comparisons = [
    ("Original", "", list(range(1, 13))),
    ("Inside recoded SST", "-window", [5, 11]),
]
for label, suffix, queries in comparisons:
    arms = []
    for mode in ("control", "candidate"):
        by_order = []
        for order in ("", "-reverse"):
            path = Path(f"{base}-{mode}{suffix}{order}") / "queries.jsonl"
            rows = {record["query"]: record for line in path.read_text().splitlines()
                    if (record := json.loads(line))}
            assert set(rows) == set(queries), path
            assert all(len(row["hot"]) == 10 and all("error" not in sample for sample in row["hot"])
                       for row in rows.values()), path
            by_order.append(rows)
        arms.append(by_order)
    print(f"## {label}\n")
    print("| Query | Control warm mean | Candidate warm mean | Change |")
    print("|---|---:|---:|---:|")
    changes = []
    for q in queries:
        left, right = [statistics.mean(row[q]["hot_avg_ms"] for row in arm) for arm in arms]
        changes.append(right / left)
        print(f"| Q{q:02} | {left:.2f} ms | {right:.2f} ms | {(right/left-1)*100:+.1f}% |")
    print(f"\nGeometric mean change {(math.exp(statistics.mean(map(math.log, changes)))-1)*100:+.1f}%.\n")
