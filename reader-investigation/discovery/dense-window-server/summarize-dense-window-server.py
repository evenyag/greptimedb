"""Summarize same-binary cache and prefetch latency, stages, CPU and memory."""
import json
import math
from pathlib import Path
from statistics import geometric_mean, mean, median

ROOT = Path(__file__).resolve().parent
PREFIX = "merge-disjoint-indexed-discovery-dedup-dense-window"
PROFILE_TARGETS = (3, 5, 10, 11)
ROLES = ("control", "combined")


def directory(role):
    return ROOT / f"{PREFIX}-{role}"


def requests(path, queries):
    rows = [json.loads(line) for line in (path / "queries.jsonl").read_text().splitlines()]
    assert sorted(row["query"] for row in rows) == list(queries), path
    for row in rows:
        assert len(row["hot"]) == 10, (path, row["query"])
        assert all("error" not in sample for sample in [row["cold"], *row["hot"]]), path
    return {row["query"]: row for row in rows}


def timings(rows):
    warm = sorted(sample["ms"] for row in rows for sample in row["hot"])
    return mean(row["cold"]["ms"] for row in rows), mean(warm), median(warm), warm[math.ceil(0.95 * len(warm)) - 1]


def print_row(query, *values):
    print(f"| Q{query:02d} | " + " | ".join(f"{value:.2f}" if isinstance(value, (int, float)) else value for value in values) + " |")


all_queries = range(1, 13)
full = {role: [requests(directory(role + suffix), all_queries) for suffix in ("", "-reverse")]
        for role in ROLES}
references = [requests(ROOT / role, all_queries) for role in ("parquet-on", "vm")]
ratios = {label: [] for label in ("first vs control", "warm vs control", "warm vs Parquet", "warm vs VM")}
print("| Query | First control | First combined | Warm control | Warm combined | p50 / p95 control | p50 / p95 combined | Parquet warm | VM warm |")
print("|---|" + "---:|" * 8)
for query in all_queries:
    control, combined = (timings([order[query] for order in full[role]]) for role in ROLES)
    parquet, vm = (reference[query]["hot_avg_ms"] for reference in references)
    for label, ratio in zip(ratios, (combined[0] / control[0], combined[1] / control[1], combined[1] / parquet, combined[1] / vm)):
        ratios[label].append(ratio)
    print_row(query, control[0], combined[0], control[1], combined[1],
              *(f"{row[2]:.2f} / {row[3]:.2f}" for row in (control, combined)), parquet, vm)

for label, samples in ratios.items():
    print(f"- Combined {label} geometric-mean ratio {geometric_mean(samples):.4f}")

stages = ("columnar_prepare_wall", "columnar_prepare_discovery_wall", "columnar_prepare_candidates",
          "columnar_series_metadata_wall", "columnar_series_fetch_wall", "columnar_series_decode",
          "columnar_series_filter", "columnar_series_materialize",
          "columnar_payload_fetch_wall", "columnar_decode", "raw_merge_pull")


def stage_totals(path):
    prefix = 'greptime_mito_read_stage_elapsed_sum{stage="'
    return {line[len(prefix):].split('"', 1)[0]: float(line.rsplit(" ", 1)[-1])
            for line in path.read_text().splitlines() if line.startswith(prefix)}


print("\n| Query | Arm | Request | " + " | ".join(stages) + " | CPU/request | Warm anon MiB |")
print("|---|---|---|" + "---:|" * (len(stages) + 2))
for query in PROFILE_TARGETS:
    for role in ROLES:
        row = json.loads((directory(role) / f"q{query:02d}-cpu-4.json").read_text())
        cpu = row["cpu_usec"]["usage_usec"] / (1000 * len(row["responses"]))
        memory = row["memory_bytes"]["warm"]
        for phase, run in (("first", 831), ("warm", 830)):
            metrics = directory(f"{role}-profile") / f"q{query:02d}-cold-{run}"
            before, after = (stage_totals(metrics.with_suffix(f".{side}.prom")) for side in ("before", "after"))
            elapsed = [1000 * (after[stage] - before.get(stage, 0)) if stage in after else "—"
                       for stage in stages]
            print_row(query, role, phase, *elapsed,
                      cpu if phase == "warm" else "—",
                      memory["anon"] / 2**20 if phase == "warm" and memory else "—")

print("\nTimes are milliseconds. First requests restart the process and retain the filesystem cache.")
print("Historic Parquet and VM references used the same query inputs. Storage stages can overlap.")
print("Control and combined each use two run orders.")

def counter_totals(path):
    prefix = 'greptime_mito_columnar_read_count{type="'
    return {line[len(prefix):].split('"', 1)[0]: int(float(line.rsplit(" ", 1)[-1]))
            for line in path.read_text().splitlines() if line.startswith(prefix)}

cache_times = ("columnar_payload_cache_read", "columnar_payload_cache_copy", "columnar_payload_cache_reserve")
cache_counts = ("column_ranges", "payload_cache_hits", "payload_cache_misses", "payload_reads")
print("\n| Query | Arm | Request | Logical ranges | Page hits | Page misses | Payload reads | Cache read ms | Copy ms | Reserve ms |")
print("|---|---|---|" + "---:|" * 7)
for query in PROFILE_TARGETS:
    for role in ROLES:
        for phase, run in (("first", 831), ("warm", 830)):
            metrics = directory(f"{role}-profile") / f"q{query:02d}-cold-{run}"
            left, right = (metrics.with_suffix(f".{side}.prom") for side in ("before", "after"))
            before_count, after_count = map(counter_totals, (left, right))
            before_time, after_time = map(stage_totals, (left, right))
            counts = [f"{after_count[key] - before_count.get(key, 0):,}" if key in after_count else "—"
                      for key in cache_counts]
            times = [1000 * (after_time[key] - before_time.get(key, 0)) if key in after_time else "—"
                     for key in cache_times]
            print_row(query, role, phase, *counts, *times)
