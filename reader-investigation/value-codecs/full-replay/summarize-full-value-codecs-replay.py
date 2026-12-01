"""Summarize both execution orders of the prepared-prefix replay."""
import json
import math
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent
BASE = "merge-disjoint-indexed-value-codecs-full"


def read(arm):
    with (ROOT / arm / "queries.jsonl").open() as source:
        rows = [json.loads(line) for line in source]
    assert len(rows) == 12
    assert {row["query"] for row in rows} == set(range(1, 13))
    for row in rows:
        assert "error" not in row["cold"], (arm, row["query"])
        assert len(row["hot"]) == 10
        assert all("error" not in item for item in row["hot"]), (arm, row["query"])
    return {row["query"]: row for row in rows}


def average(arm, query, field):
    return statistics.mean(rows[query][field] for rows in arms[arm])


def gmean(ratios):
    return math.exp(statistics.mean(map(math.log, ratios)))


arms = {arm: [read(f"{BASE}-{arm}{suffix}") for suffix in ("", "-reverse")]
        for arm in ("control", "candidate")}
vm = read("vm")
parquet = read("parquet-on")
warm_changes = []
vm_ratios = []
parquet_ratios = []
print("| Query | VictoriaMetrics | Parquet | Original codec | Adaptive codec | Warm change |")
print("|---|---:|---:|---:|---:|---:|")
for query in range(1, 13):
    vm_ms = vm[query]["hot_avg_ms"]
    parquet_ms = parquet[query]["hot_avg_ms"]
    left = average("control", query, "hot_avg_ms")
    right = average("candidate", query, "hot_avg_ms")
    warm_changes.append(right / left)
    vm_ratios.append(right / vm_ms)
    parquet_ratios.append(right / parquet_ms)
    print(f"| Q{query:02} | {vm_ms:.2f} ms | {parquet_ms:.2f} ms | {left:.2f} ms | {right:.2f} ms | {(right/left-1)*100:+.1f}% |")

print(f"\nGeometric mean warm change {(gmean(warm_changes)-1)*100:+.1f}%. "
      f"Adaptive-codec latency is {gmean(vm_ratios):.2f}× VictoriaMetrics and "
      f"{gmean(parquet_ratios):.2f}× Parquet.")
