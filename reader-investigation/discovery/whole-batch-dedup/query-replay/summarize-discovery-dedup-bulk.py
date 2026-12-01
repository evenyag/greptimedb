"""Summarize paired all-query HTTP measurements and representative Mito stages."""
import json
import math
from pathlib import Path
from statistics import mean, median

root = Path(__file__).resolve().parent
base = "merge-disjoint-indexed-discovery-dedup"
roles = ("reference", "bulk", "combined")


def read(name):
    rows = [json.loads(line) for line in (root / name / "queries.jsonl").read_text().splitlines()]
    assert sorted(row["query"] for row in rows) == list(range(1, 13)), name
    assert all(len(row["hot"]) == 10 and "error" not in row["cold"]
               and all("error" not in request for request in row["hot"]) for row in rows), name
    return {row["query"]: row for row in rows}


data = {role: [read(f"{base}-{role}{suffix}") for suffix in ("", "-reverse")] for role in roles}
vm = read("vm")
parquet = read("parquet-on")
ratios = {key: [] for key in ("bulk", "combined", "first", "vm", "parquet")}
print("| Query | Warm reference | Warm bulk | Warm combined | First reference | First bulk | First combined | Parquet warm | VM warm |")
print("|---|" + "---:|" * 8)
percentiles = {}
for query in range(1, 13):
    warm, first, durations = {}, {}, {}
    for role, orders in data.items():
        durations[role] = sorted(sample["ms"] for arm in orders for sample in arm[query]["hot"])
        warm[role] = mean(durations[role])
        first[role] = mean(arm[query]["cold"]["ms"] for arm in orders)
    vm_ms = vm[query]["hot_avg_ms"]
    parquet_ms = parquet[query]["hot_avg_ms"]
    for role in ("bulk", "combined"):
        ratios[role].append(warm[role] / warm["reference"])
    ratios["first"].append(first["combined"] / first["reference"])
    ratios["vm"].append(warm["combined"] / vm_ms)
    ratios["parquet"].append(warm["combined"] / parquet_ms)
    cells = [*warm.values(), *first.values(), parquet_ms, vm_ms]
    print(f"| Q{query:02d} | " + " | ".join(f"{value:.2f}" for value in cells) + " |")
    percentiles[query] = [(median(samples), samples[math.ceil(len(samples) * 0.95) - 1])
                          for samples in durations.values()]

print()
print("Times are milliseconds. First requests use a fresh process with the filesystem cache retained.")
print()
for mode, values in ratios.items():
    print(f"- {mode} geometric mean ratio {math.exp(mean(map(math.log, values))):.4f}")

print()
print("| Query | Reference p50 / p95 | Bulk p50 / p95 | Combined p50 / p95 |")
print("|---|---:|---:|---:|")
for query, pairs in percentiles.items():
    print(f"| Q{query:02} | " + " | ".join(f"{p50:.2f} / {p95:.2f}" for p50, p95 in pairs) + " |")

stages = ("columnar_prepare_wall", "columnar_prepare_discovery_wall", "columnar_prepare_candidates",
          "columnar_payload_fetch_wall", "columnar_decode", "raw_merge_pull")
print()
print("| Query | Arm | " + " | ".join(stages) + " |")
print("|---|---|" + "---:|" * len(stages))


def read_stages(path):
    prefix = 'greptime_mito_read_stage_elapsed_sum{stage="'
    return {line[len(prefix):].split('"', 1)[0]: float(line.rsplit(" ", 1)[-1])
            for line in path.read_text().splitlines() if line.startswith(prefix)}


for query in (5, 11):
    for role in roles:
        path = root / f"{base}-{role}-profile" / f"q{query:02d}-cold-805"
        before, after = (read_stages(path.with_suffix(f".{side}.prom")) for side in ("before", "after"))
        cells = [f"{1000 * (after[stage] - before.get(stage, 0)):.2f}" if stage in after else "—"
                 for stage in stages]
        print(f"| Q{query:02d} | {role} | " + " | ".join(cells) + " |")
print()
print("Stage metrics accumulate across workers and can overlap.")
