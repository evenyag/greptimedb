"""Report both paired effects of a new range kernel and rewritten sample files."""
import gzip
import json
import math
import sys
from pathlib import Path
from statistics import geometric_mean, mean, median

root = Path(__file__).resolve().parent
prefix = "merge-disjoint-indexed-discovery-dedup-shuffle-rate"
archived = (root / "fixture-rewrites.jsonl").exists()


def directory(role):
    return root / (role if archived else f"{prefix}-{role}")


def read_metrics(path):
    if archived:
        return gzip.open(path.with_suffix(path.suffix + ".gz"), "rt")
    return path.open()


def load(path):
    rows = {row["query"]: row for row in map(json.loads, path.read_text().splitlines())}
    assert sorted(rows) == list(range(1, 13)), path
    assert all(len(row["hot"]) == 10 and all("error" not in sample
               for sample in [row["cold"], *row["hot"]]) for row in rows.values()), path
    return rows

roles = ("control", "combined-original", "combined")
data = [[load(directory(role + suffix) / "queries.jsonl") for suffix in ("", "-reverse")] for role in roles]
parquet = load(root / "parquet-on/queries.jsonl")
vm = [load(root / name / "queries.jsonl") for name in ("vm-coalesced-reference", "vm-coalesced-reference-repeat")]
def timings(rows):
    warm = sorted(sample["ms"] for row in rows for sample in row["hot"])
    first = mean(row["cold"]["ms"] for row in rows)
    return first, mean(warm), median(warm), warm[math.ceil(0.95 * len(warm)) - 1]


def per_query(query):
    arms = [timings([order[query] for order in group]) for group in data]
    return (*arms, timings([parquet[query]]), timings([order[query] for order in vm]))


labels = ("Control", "Cursor on original", "Cursor + rewritten", "Parquet cache-on", "VictoriaMetrics")
print("| Query | " + " | ".join(f"{name} first / warm" for name in labels) + " |")
print("|---|" + "---:|" * len(labels))
ratios = {description: [] for description in (
    "Cursor / control", "Rewritten / original", "Rewritten / control",
    "Rewritten / Parquet", "Rewritten / VictoriaMetrics",
)}
for query in range(1, 13):
    arms = per_query(query)
    fields = [f"{first:.2f} / {warm:.2f}" for first, warm, *_ in arms]
    print(f"| Q{query:02} | " + " | ".join(fields) + " |")
    old, cursor, both, pq, victoria = (arm[1] for arm in arms)
    for samples, ratio in zip(ratios.values(),
                              (cursor / old, both / cursor, both / old, both / pq, both / victoria), strict=True):
        samples.append(ratio)
print()
for name, values in ratios.items():
    print(f"- {name} warm geometric-mean ratio {geometric_mean(values):.4f}")

print("\n| Query | " + " | ".join(f"{name} p50 / p95" for name in labels) + " |")
print("|---|" + "---:|" * len(labels))
for query in range(1, 13):
    fields = [f"{p50:.2f} / {p95:.2f}" for _, _, p50, p95 in per_query(query)]
    print(f"| Q{query:02} | " + " | ".join(fields) + " |")
print("\n| Arm | First latency, forward / reverse geometric mean | Warm latency, forward / reverse geometric mean |")
print("|---|---:|---:|")
for label, orders in zip(labels, (*data, [parquet], vm), strict=True):
    if len(orders) != 2:
        continue
    first = [geometric_mean(row["cold"]["ms"] for row in order.values()) for order in orders]
    warm = [geometric_mean(timings([row])[1] for row in order.values()) for order in orders]
    print(f"| {label} | {first[0]:.2f} / {first[1]:.2f} | {warm[0]:.2f} / {warm[1]:.2f} |")
print("\nTimes are in ms. First requests use a fresh server process. Filesystem caches are not flushed.")
print("Run-order views expose residual differences in filesystem cache residency or host load.")
print("VictoriaMetrics has result caching disabled. Parquet is the earlier range-cache-on reference.")
print("Control, cursor, rewritten and VictoriaMetrics each use two run orders.")

if "--latency-only" in sys.argv:
    sys.exit(0)

stages = ("columnar_payload_fetch_wall", "columnar_decode", "dense_float_numbers",
          "dense_timestamp_numbers", "dense_sequence_numbers", "dense_operations", "raw_merge_pull")

def stage_totals(path):
    prefix = 'greptime_mito_read_stage_elapsed_sum{stage="'
    with read_metrics(path) as lines:
        return {line[len(prefix):].split('"', 1)[0]: float(line.rsplit(" ", 1)[-1])
                for line in lines if line.startswith(prefix)}

print("\n| Query | Arm | Request | Payload fetch | Decode | Float decode | Timestamp decode | Sequence decode | Operation decode | Raw merge pull | Warm CPU/request |")
print("|---|---|---|" + "---:|" * 8)
for query in (3, 5, 10, 11):
    for role in roles:
        counters = json.loads((directory(role) / f"q{query:02d}-cpu-4.json").read_text())
        assert len(counters["responses"]) == 20
        cpu = counters["cpu_usec"]["usage_usec"] / (1000 * len(counters["responses"]))
        for phase, run in (("first", 831), ("warm", 830)):
            metrics = directory(role if archived else role + "-profile") / f"q{query:02d}-cold-{run}"
            before, after = (stage_totals(metrics.with_suffix(f".{side}.prom")) for side in ("before", "after"))
            values = [f"{1000 * (after[name] - before.get(name, 0)):.2f}" if name in after else "—"
                      for name in stages]
            values.append(f"{cpu:.2f}" if phase == "warm" else "—")
            print(f"| Q{query:02d} | {role} | {phase} | " + " | ".join(values) + " |")
print("\nStage times are cumulative across workers, and stages can overlap or include upstream work.")
