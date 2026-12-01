"""Verify active paths and summarize the paired full-server replay."""
import argparse
import json
import math
import re
from pathlib import Path
from statistics import geometric_mean, mean, median
from runpy import run_path

ROOT = Path(__file__).resolve().parent
parser = argparse.ArgumentParser()
parser.add_argument("--fresh-refs", action="store_true")
args = parser.parse_args()
archive = (ROOT / "raw").is_dir()
input_root = ROOT / "raw" if archive else ROOT
BASE = "merge-disjoint-indexed-discovery-dedup-fast-path"
ARMS = ("baseline", "varint", "typed", "typed-scalar", "rewritten")
REFS = ("Parquet cache-on", "VictoriaMetrics")
TYPED = "greptime_promql_typed_scan_partitions_total"
SCALAR = 'greptime_mito_columnar_read_count{type="sample_scalar_put_blocks"}'
STAGES = (
    "columnar_payload_fetch_wall", "columnar_decode", "dense_float_numbers",
    "dense_sequence_numbers", "dense_operations", "raw_merge_pull",
)
CPU_GROUPS = {
    "Dense codec": {"Dense sample codec", "Zstd decode"},
    "Merge and dedup": {
        "Mito merge", "Mito dedup", "Direct raw cursor merge and dedup",
        "Direct raw chunk assembly", "Merge primitive gather", "Merge key dictionary gather",
        "Merge output batch assembly", "Dedup adjacent key and timestamp check", "Dedup delete filtering",
    },
    "Range evaluation": {"PromQL range evaluation"},
    "Framing and repartition": {"Series framing and repartition"},
}
profile = run_path(str(ROOT / "summarize-key-join-framing.py"))["profile"]


def directory(arm):
    return input_root / (arm if archive else f"{BASE}-{arm}")


def observations(directory):
    rows = [json.loads(line) for line in (directory / "queries.jsonl").read_text().splitlines()]
    assert sorted(row["query"] for row in rows) == list(range(1, 13)), directory
    for row in rows:
        assert len(row["hot"]) == 10 and all(
            "error" not in sample for sample in (row["cold"], *row["hot"])
        ), (directory, row["query"])
    return {row["query"]: row for row in rows}


def timings(rows):
    warm = sorted(sample["ms"] for row in rows for sample in row["hot"])
    return mean(row["cold"]["ms"] for row in rows), mean(warm), median(warm), warm[math.ceil(len(warm) * 0.95)-1]


def counters(query, arm):
    def read(path):
        return {
            fields[0]: float(fields[-1])
            for line in path.read_text().splitlines()
            if (fields := line.split()) and fields[0] in (TYPED, SCALAR)
        }
    profile_dir = directory(f"{arm}-profile")
    before, after = [read(profile_dir / f"q{query:02d}-cold-830.{part}.prom") for part in ("before", "after")]
    return int(after.get(TYPED, 0) - before.get(TYPED, 0)), int(after.get(SCALAR, 0) - before.get(SCALAR, 0))


data = {arm: [observations(directory(arm + suffix)) for suffix in ("", "-reverse")] for arm in ARMS}
if args.fresh_refs:
    data[REFS[0]] = [observations(input_root / f"parquet-on-scan-fast-path-reference-{order}")
                     for order in ("forward", "reverse")]
    data[REFS[1]] = [observations(input_root / f"vm-scan-fast-path-reference-{order}")
                     for order in ("forward", "reverse")]
else:
    data[REFS[0]] = [observations(input_root / "parquet-on")]
    data[REFS[1]] = [observations(input_root / name)
                     for name in ("vm-coalesced-reference", "vm-coalesced-reference-repeat")]
per_query = {
    key: {query: timings([order[query] for order in orders]) for query in range(1, 13)}
    for key, orders in data.items()
}

for label, positions in (("first / warm", (0, 1)), ("warm p50 / p95", (2, 3))):
    print(f"\n### {label}\n")
    print("| Query | " + " | ".join(data) + " |")
    print("|---|" + "---:|" * len(data))
    for q in range(1, 13):
        cells = [" / ".join(f"{per_query[role][q][pos]:.2f}" for pos in positions) for role in data]
        print(f"| Q{q:02} | " + " | ".join(cells) + " |")

print("\n### Geometric-mean warm ratios\n")
for baseline, candidate in zip(ARMS, ARMS[1:]):
    ratio = geometric_mean(per_query[candidate][q][1] / per_query[baseline][q][1] for q in range(1, 13))
    print(f"- {candidate} / {baseline} {ratio:.4f}")
for candidate in ("typed-scalar", "rewritten"):
    for baseline in ("baseline", *REFS):
        ratio = geometric_mean(per_query[candidate][q][1] / per_query[baseline][q][1] for q in range(1, 13))
        print(f"- {candidate} / {baseline} {ratio:.4f}")

def stage_totals(query, arm, run):
    stage = re.compile(r'^greptime_mito_read_stage_elapsed_sum\{stage="([^"]+)"\} (\S+)$')
    def load(side):
        path = directory(f"{arm}-profile") / f"q{query:02d}-cold-{run}.{side}.prom"
        return {
            match.group(1): float(match.group(2))
            for line in path.read_text().splitlines()
            if (match := stage.match(line))
        }
    before, after = (load(side) for side in ("before", "after"))
    return [1000 * (after[name] - before.get(name, 0)) if name in after else None for name in STAGES]


print("\n| Query | Arm | Typed partitions | Scalar-put blocks | CPU ms per warm request | " + " | ".join(CPU_GROUPS) + " |")
print("|---|---|" + "---:|" * (3 + len(CPU_GROUPS)))
for query in (3, 11):
    for arm in ARMS:
        typed, blocks = counters(query, arm)
        assert (typed > 0) == (arm in ARMS[2:]), (query, arm, typed)
        assert (blocks > 0) == (arm in ARMS[3:]), (query, arm, blocks)
        sample = json.loads((directory(arm) / f"q{query:02d}-cpu-4.json").read_text())
        cpu = sample["cpu_usec"]["usage_usec"] / (1000 * len(sample["responses"]))
        counts = profile(directory(arm) / (f"q{query:02d}.svg.gz" if archive else f"q{query:02d}.svg"))
        total = sum(counts.values())
        categories = [
            cpu * sum(n for (category, _), n in counts.items() if category in names) / total
            for names in CPU_GROUPS.values()
        ]
        print(f"| Q{query:02} | {arm} | {typed} | {blocks} | {cpu:.2f} | " +
              " | ".join(f"{value:.2f}" for value in categories) + " |")

print("\n| Query | Arm | Request | " + " | ".join(STAGES) + " |")
print("|---|---|---|" + "---:|" * len(STAGES))
for query in (3, 11):
    for arm in ARMS:
        for phase, run in (("first", 831), ("warm", 830)):
            times = stage_totals(query, arm, run)
            text = " | ".join(f"{value:.2f}" if value is not None else "—" for value in times)
            print(f"| Q{query:02} | {arm} | {phase} | {text} |")

print("\nAll latencies and CPU estimates are in ms. First requests start a fresh server without flushing the filesystem cache.")
print("References use the refreshed replay." if args.fresh_refs else "References use the earlier replay.")
print("Storage stage times are cumulative across workers and can overlap. Profile categories scale exclusive samples to CPU per request.")
