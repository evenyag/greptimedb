"""Attribute exclusive CPU samples to current short-query stages."""
import json
from pathlib import Path
from runpy import run_path
from statistics import mean

root = Path(__file__).resolve().parent
profile = run_path(str(root / "summarize-key-join-framing.py"))["profile"]
base = root / "merge-disjoint-indexed-discovery-dedup-shuffle-rate-combined"
profile_dir = base.with_name(base.name + "-profile")
queries = (1, 6, 7, 12)
references = [
    {row["query"]: row for row in map(json.loads, (root / arm / "queries.jsonl").read_text().splitlines())}
    for arm in ("vm-coalesced-reference", "vm-coalesced-reference-repeat")
]
latencies = [
    {row["query"]: row for row in map(json.loads, (folder / "queries.jsonl").read_text().splitlines())}
    for folder in (base, base.with_name(base.name + "-reverse"))
]
groups = {
    "Planning": {"Query planning"},
    "Sample/index": {
        "Zstd decode", "Dense sample codec", "Sample page cache", "Other Narthex scan",
        "IPC decode", "Series index reads", "Sparse key conversion", "Sample conversion",
        "Raw series adaptation",
    },
    "Merge and dedup": {
        "Mito merge", "Mito dedup", "Direct raw cursor merge and dedup",
        "Direct raw chunk assembly", "Merge primitive gather", "Merge key dictionary gather",
        "Merge output batch assembly", "Dedup adjacent key and timestamp check",
        "Dedup delete filtering",
    },
    "Framing/routing": {"Series framing and repartition"},
    "Scheduler/blocking": {"Scheduler and blocking I/O"},
}

print("| Query | Narthex warm ms | VM warm ms | Total CPU ms | " + " | ".join(groups) + " |")
print("|---|" + "---:|" * (3 + len(groups)))
for q in queries:
    sample = json.loads((base / f"q{q:02d}-cpu-8.json").read_text())
    count = len(sample["responses"])
    assert count == 20
    cpu = sample["cpu_usec"]["usage_usec"] / (1000 * count)
    counts = profile(profile_dir / f"q{q:02d}.svg")
    assert sum(counts.values()) > 0
    def warm(data):
        return mean(t["ms"] for arm in data for t in arm[q]["hot"])
    vals = [warm(latencies), warm(references), cpu]
    for tags in groups.values():
        vals.append(cpu * sum(n for (tag, _), n in counts.items() if tag in tags) / sum(counts.values()))
    print(f"| Q{q:02} | " + " | ".join(f"{value:.2f}" for value in vals) + " |")
print("\nCPU estimates scale exclusive flamegraph samples by independent request CPU totals.")
print("Categories omit the rest of the HTTP and query pipeline. CPU spans workers and differs from wall latency.")
