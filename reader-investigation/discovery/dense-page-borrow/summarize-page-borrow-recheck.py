"""Compare cached sample-page borrowing in paired runs."""
import json
from pathlib import Path
from statistics import geometric_mean, mean

base = "merge-disjoint-indexed-discovery-dedup-next-page-borrow"

def directory(arm):
    return Path(f"{base}-{arm}")

def records(arm):
    rows = [json.loads(line) for line in (directory(arm) / "queries.jsonl").read_text().splitlines()]
    assert len(rows) == 4
    for row in rows:
        assert len(row["hot"]) == 10
        assert all("error" not in request for request in [row["cold"], *row["hot"]])
    return {row["query"]: row for row in rows}

arms = ("control", "borrow")
data = {arm: [records(arm + suffix) for suffix in ("", "-reverse")] for arm in arms}
ratios = []
print("| Query | First control | First borrow | Warm control | Warm borrow | CPU control | CPU borrow | Warm anon control MiB | Warm anon borrow MiB |")
print("|---|" + "---:|" * 8)
for query in (3, 5, 10, 11):
    first, warm, cpu, memory = [], [], [], []
    for arm in arms:
        runs = data[arm]
        first.append(mean(run[query]["cold"]["ms"] for run in runs))
        warm.append(mean(request["ms"] for run in runs for request in run[query]["hot"]))
        trace = json.loads((directory(arm) / f"q{query:02d}-cpu-4.json").read_text())
        cpu.append(trace["cpu_usec"]["usage_usec"] / (1000 * len(trace["responses"])))
        memory.append(trace["memory_bytes"]["warm"]["anon"] / 2**20)
    ratios.append(warm[1] / warm[0])
    print(f"| Q{query:02d} | " + " | ".join(f"{x:.2f}" for x in [*first, *warm, *cpu, *memory]) + " |")

print()
print(f"Warm geometric-mean ratio {geometric_mean(ratios):.4f}. Times are milliseconds.")
