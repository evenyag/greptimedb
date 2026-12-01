"""Estimate where the routed build spends CPU using exclusive flamegraph buckets."""
import json
from pathlib import Path
from runpy import run_path

root = Path(__file__).resolve().parent
archive = root.parent / "native-merge/flat-raw-output/query-replay-routed"
profile = run_path(str(archive / "summarize-direct-raw-flamegraphs.py"))["profile"]
ref = root / "merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate"
scan_groups = {
    "Zstd decode", "Dense sample codec", "Sample page cache", "Other Narthex scan",
    "IPC decode", "Series index reads", "Sparse key conversion",
    "Raw series adaptation", "Sample conversion",
}
merge_groups = {
    "Direct raw chunk assembly", "Direct raw cursor merge and dedup", "Mito merge", "Mito dedup",
    "Merge key dictionary gather", "Merge primitive gather", "Merge output batch assembly",
    "Dedup adjacent key and timestamp check", "Dedup delete filtering",
}


def cpu(directory, name):
    record = json.loads((directory / f"{name}-cpu-1.json").read_text())
    return record["cpu_usec"]["usage_usec"] / len(record["responses"]) / 1000


print("| Query | Narthex CPU | VictoriaMetrics CPU | Scan estimate | Merge estimate | Range evaluation estimate | Other estimate |")
print("|---|---:|---:|---:|---:|---:|---:|")
for q in (5, 6, 10, 11):
    name = f"q{q:02d}"
    data_root = archive if q in (5, 11) else root
    selected = data_root / ref.name
    total, vm = cpu(selected, name), cpu(data_root / "vm", name)
    counts = profile(selected / f"{name}.svg")
    factor = total / sum(counts.values())
    scan = factor * sum(counts[k] for k in scan_groups)
    merge = factor * sum(counts[k] for k in merge_groups)
    rate = factor * counts["PromQL range evaluation"]
    print(f"| Q{q:02d} | " + " | ".join(f"{val:.2f}" for val in
          (total, vm, scan, merge, rate, total - scan - merge - rate)) + " |")
print()
print("All units are CPU milliseconds per warm request. Estimates multiply exclusive")
print("sample shares by independent cgroup measurements. Runtime and I/O scheduler")
print("samples are in Other, which can include storage work. The estimates measure")
print("CPU and do not predict latency savings on a parallel request.")
