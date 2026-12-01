"""Compare both orders of direct raw output and the retained engine baselines."""
import math
import sys
from pathlib import Path
import json
import statistics

root = Path(__file__).resolve().parent
base = "merge-disjoint-indexed-value-codecs-prefix-raw-routed"

def load(name):
    rows = [json.loads(line) for line in (root / name / "queries.jsonl").read_text().splitlines()]
    assert sorted(row["query"] for row in rows) == list(range(1, 13)), name
    assert all("error" not in row["cold"] and len(row["hot"]) == 10 for row in rows), name
    assert all("error" not in result for row in rows for result in row["hot"]), name
    return {row["query"]: row for row in rows}

def gmean(values):
    return math.exp(statistics.mean(map(math.log, values)))

arms = {mode: [load(f"{base}-{mode}{suffix}") for suffix in ("", "-reverse")]
        for mode in ("control", "candidate")}
vm, parquet = load("vm"), load("parquet-on")
all_ratios = {name: [] for name in ("warm", "first", "vm", "parquet")}
print("| Query | First request, flat → raw (ms) | Warm mean, flat → raw (ms) | Warm change | Parquet warm (ms) | VM warm (ms) |")
print("|---|---:|---:|---:|---:|---:|")
for query in range(1, 13):
    cold, warm = {}, {}
    for mode, orders in arms.items():
        cold[mode] = statistics.mean(order[query]["cold"]["ms"] for order in orders)
        warm[mode] = statistics.mean(order[query]["hot_avg_ms"] for order in orders)
    vm_ms, parquet_ms = vm[query]["hot_avg_ms"], parquet[query]["hot_avg_ms"]
    ratio = warm["candidate"] / warm["control"]
    all_ratios["warm"].append(ratio)
    all_ratios["first"].append(cold["candidate"] / cold["control"])
    all_ratios["vm"].append(warm["candidate"] / vm_ms)
    all_ratios["parquet"].append(warm["candidate"] / parquet_ms)
    print(f'| Q{query:02d} | {cold["control"]:.2f} → {cold["candidate"]:.2f} |'
          f' {warm["control"]:.2f} → {warm["candidate"]:.2f} | {(ratio-1)*100:+.1f}% |'
          f' {parquet_ms:.2f} | {vm_ms:.2f} |')
print(f"\nWarm geometric mean change **{(gmean(all_ratios['warm'])-1)*100:+.1f}%**. "
      f"First-request change **{(gmean(all_ratios['first'])-1)*100:+.1f}%**. "
      f"Warm latency is **{gmean(all_ratios['parquet']):.2f}× Parquet** and "
      f"**{gmean(all_ratios['vm']):.2f}× VictoriaMetrics**.")


if "--percentiles" in sys.argv:
    print()
    print("| Query | Flat p50 (ms) | Combined p50 (ms) | Flat p95 (ms) | Combined p95 (ms) |")
    print("|---|---:|---:|---:|---:|")
    for query in range(1, 13):
        distributions = {
            mode: sorted(hot["ms"] for order in orders for hot in order[query]["hot"])
            for mode, orders in arms.items()
        }
        medians = [statistics.median(series) for series in distributions.values()]
        p95s = [series[math.ceil(len(series) * 0.95) - 1] for series in distributions.values()]
        print(f"| Q{query:02} | " + " | ".join(f"{value:.2f}" for value in [*medians, *p95s]) + " |")
    print()
    print("Percentiles use 20 warm requests per query and arm, pooled across the two orders.")
