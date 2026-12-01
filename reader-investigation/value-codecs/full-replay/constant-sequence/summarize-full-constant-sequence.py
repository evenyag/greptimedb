"""Compare two execution orders of the file-maximum sequence rewrite."""
from collections import defaultdict
import json
import math
from pathlib import Path
import statistics

root = Path(__file__).resolve().parent
base = "merge-disjoint-indexed-value-codecs-prefix-sequence"

def load(path):
    rows = list(map(json.loads, (root / path / "queries.jsonl").read_text().splitlines()))
    assert sorted(row["query"] for row in rows) == list(range(1, 13))
    assert all("error" not in row["cold"] for row in rows)
    assert all(len(row["hot"]) == 10 and all("error" not in hot for hot in row["hot"]) for row in rows)
    return {row["query"]: row for row in rows}

samples = defaultdict(list)
for mode in ("control", "constant"):
    for suffix in ("", "-reverse"):
        samples[mode].append(load(f"{base}-{mode}{suffix}"))
vm = load("vm")
parquet = load("parquet-on")

def combine(mode, query):
    rows = [order[query] for order in samples[mode]]
    return (statistics.mean(row["cold"]["ms"] for row in rows),
            statistics.mean(row["hot_avg_ms"] for row in rows))

def geomean(values):
    return math.exp(statistics.mean(map(math.log, values)))

print("| Query | First request, per row → file max (ms) | Warm mean, per row → file max (ms) | Warm change | Parquet warm (ms) | VM warm (ms) |")
print("|---|---:|---:|---:|---:|---:|")
cold_change = []
warm_change = []
vm_gap = []
parquet_gap = []
for query in range(1, 13):
    old_cold, old_hot = combine("control", query)
    cold, hot = combine("constant", query)
    delta = hot / old_hot
    vm_mean = vm[query]["hot_avg_ms"]
    parquet_mean = parquet[query]["hot_avg_ms"]
    cold_change.append(cold / old_cold)
    warm_change.append(delta)
    vm_gap.append(hot / vm_mean)
    parquet_gap.append(hot / parquet_mean)
    print(f"| Q{query:02d} | {old_cold:.2f} → {cold:.2f} | {old_hot:.2f} → {hot:.2f} |"
          f" {(delta-1)*100:+.1f}% | {parquet_mean:.2f} | {vm_mean:.2f} |")

print(f"\nWarm geometric mean change **{(geomean(warm_change)-1)*100:+.1f}%**. "
      f"First-request geometric mean change **{(geomean(cold_change)-1)*100:+.1f}%**. "
      f"Warm file-maximum latency is **{geomean(parquet_gap):.2f}× Parquet** and "
      f"**{geomean(vm_gap):.2f}× VictoriaMetrics**.")
fresh = json.loads((root / "value-sequences-constant-fixture/storage.json").read_text())["totals"]
original = json.loads((root / "dense-sst-space-by-component.jsonl").read_text().splitlines()[-1])["totals"]
assert fresh["rows"] == original["rows"] and fresh["blocks"] == original["blocks"]
sequence = [original["sequence"]/2**20, fresh["sequence"]/2**20]
total = [original["sample_bytes"]/2**30, fresh["sample_bytes"]/2**30]
print(f"\nAcross {fresh['rows']:,} dense rows in {fresh['blocks']:,} blocks, "
      f"sequence payload fell from **{sequence[0]:.1f} to {sequence[1]:.1f} MiB**. "
      f"Dense sample parts fell from **{total[0]:.2f} to {total[1]:.2f} GiB**.")
