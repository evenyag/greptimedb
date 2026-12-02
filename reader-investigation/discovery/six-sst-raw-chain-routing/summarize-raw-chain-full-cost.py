"""Summarize request timings, exclusive CPU, and cumulative read stages."""
import argparse
import gzip
from collections import Counter
import json
from pathlib import Path
import re
from runpy import run_path
from statistics import mean

base = "merge-disjoint-indexed-discovery-dedup-fast-path-raw-chain-cost-"
groups = {
    "Planning": {"Query planning"},
    "Index and discovery": {"Series index reads", "Sparse key conversion"},
    "Samples and decode": {"Other Narthex scan", "Dense sample codec", "Zstd decode",
                           "Sample page cache", "IPC decode", "Raw series adaptation", "Sample conversion"},
    "Merge and dedup": {"Mito merge", "Mito dedup", "Direct raw cursor merge and dedup", "Direct raw chunk assembly",
                        "Merge key dictionary gather", "Merge primitive gather", "Merge output batch assembly",
                        "Dedup adjacent key and timestamp check", "Dedup delete filtering"},
    "Framing and routing": {"Series framing and repartition", "Native frame pipeline"},
    "Range evaluation": {"PromQL range evaluation"},
    "Aggregation": {"Native aggregation"},
    "Response assembly and serialization": {"Prometheus response"},
    "Scheduling and I/O": {"Scheduler and blocking I/O"},
}
storage = {
    "Prepare/discovery": "columnar_prepare_wall",
    "Sample metadata": "columnar_metadata_wall",
    "Sample fetch": "columnar_payload_fetch_wall",
    "Sample decode": "columnar_decode",
    "Adapt": "columnar_sample_adapt",
    "Raw merge pull": "raw_merge_pull",
}
verify_counts = ("blocks", "key_only_blocks", "key_only_rows", "sample_payload_rows", "decoded_rows",
                 "sample_scalar_put_blocks", "batches", "output_rows")


def delta(path, metric, label):
    regex = re.compile(rf'^{metric}\{{{label}="([^"]+)"\}} (\S+)$', re.M)
    def read_phase(phase):
        file = path.with_suffix(f".{phase}.prom")
        if file.exists():
            return file.read_text()
        with gzip.open(file.with_suffix(".prom.gz"), "rt") as source:
            return source.read()

    before, after = [
        {key: float(value) for key, value in regex.findall(read_phase(phase))}
        for phase in ("before", "after")
    ]
    return {key: value - before.get(key, 0) for key, value in after.items()}


def print_table(headers, rows):
    print("| " + " | ".join(headers) + " |")
    print("|" + "---|" * len(headers))
    for row in rows:
        print("| " + " | ".join(row) + " |")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--arm-prefix", default=base)
    parser.add_argument("--classifier", type=Path, required=True)
    parser.add_argument("--arms", nargs="+", default=["control", "candidate"])
    args = parser.parse_args()
    profile = run_path(str(args.classifier))["profile"]
    profile.__globals__["CATEGORIES"].append((
        "Prometheus response",
        re.compile(r"servers::http::result::prometheus_resp::.*(?:from_query_result|into_response|serialize)"),
    ))
    counts_by_arm = {}
    for arm in args.arms:
        directory = args.root / f"{args.arm_prefix}{arm}"
        cpu_rows, wall_rows = [], []
        counts_by_arm[arm] = {}
        for q in range(1, 13):
            prefix = f"q{q:02d}"
            sample = json.loads((directory / f"{prefix}-cpu-4.json").read_text())
            cpu = sample["cpu_usec"]["usage_usec"] / (1000 * len(sample["responses"]))
            assert len(sample["responses"]) == 20 and all("error" not in row for row in sample["responses"])
            svg = directory / f"{prefix}.svg"
            if not svg.exists():
                svg = svg.with_suffix(".svg.gz")
            samples = profile(svg)
            total = sum(samples.values())
            categories = Counter()
            for (stage, symbol), n in samples.items():
                categories["Native aggregation" if "fold_dense_sum" in symbol else stage] += n
            distributed = [sum(categories[label] for label in labels) * cpu / total for labels in groups.values()]
            warm = mean(row["ms"] for row in sample["responses"])
            cpu_values = [warm, cpu, *distributed, max(0, cpu - sum(distributed))]
            cpu_rows.append([
                prefix.upper(),
                *(f"{value:.2f}" for value in cpu_values[:2]),
                *(f"{value:.2f} ({100 * value / cpu:.1f}%)" for value in cpu_values[2:]),
            ])

            for run, phase in ((880, "First"), (881, "Warm")):
                file = directory / f"{prefix}-cold-{run}"
                wall = json.loads(file.with_suffix(".json").read_text())["ms"]
                query = delta(file, "greptime_query_stage_elapsed_sum", "stage")
                read = delta(file, "greptime_mito_read_stage_elapsed_sum", "stage")
                all_counts = delta(file, "greptime_mito_columnar_read_count", "type")
                counts = tuple(int(all_counts.get(key, 0)) for key in verify_counts)
                counts_by_arm[arm][(q, phase)] = counts
                plan = sum(query.get(key, 0) for key in ("parse_promql", "create_physicalplan", "optimize_physicalplan"))
                stages = [wall, 1000 * plan, *(1000 * read.get(key, 0) for key in storage.values())]
                wall_rows.append([prefix.upper(), phase, *(f"{value:.2f}" for value in stages), str(counts[0])])
        print(f"\n## {arm.capitalize()} warm CPU\n")
        print_table(["Query", "Warm wall", "Total CPU", *groups, "Other"], cpu_rows)
        print(f"\n## {arm.capitalize()} storage and planning timers\n")
        print_table(["Query", "Request", "Wall", "Planning", *storage, "Dense blocks"], wall_rows)
    if len(counts_by_arm) == 2:
        left, right = counts_by_arm.values()
        for key in left:
            assert left[key] == right[key], (key, dict(zip(verify_counts, left[key])), dict(zip(verify_counts, right[key])))
        print("\nAll eight dense block counters matched in both request phases for all 12 queries.")
    print("\nTimes are milliseconds. Exclusive CPU is scaled from profile samples to per-request cgroup CPU. "
          "The wall timer observations are separate first and warm requests. Stage timers sum across workers and can overlap. "
          "Raw merge pull includes upstream waits and is not merge self CPU.")


if __name__ == "__main__":
    main()
