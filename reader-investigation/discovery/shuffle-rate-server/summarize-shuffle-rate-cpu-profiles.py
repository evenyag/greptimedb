"""Attribute sampled warm CPU and scale profile shares to separate request CPU runs."""
import json
from pathlib import Path
from runpy import run_path

root = Path(__file__).resolve().parent
load_profile = run_path(str(root / "summarize-key-join-framing.py"))["profile"]

base = "merge-disjoint-indexed-discovery-dedup-shuffle-rate"
archived = (root / "fixture-rewrites.jsonl").exists()
groups = {
    "Sample scan and decode": {
        "Zstd decode", "Dense sample codec", "Sample page cache", "Other Narthex scan",
        "IPC decode", "Series index reads", "Sparse key conversion", "Sample conversion",
        "Raw series adaptation",
    },
    "Merge and dedup": {
        "Mito merge", "Mito dedup", "Direct raw cursor merge and dedup", "Direct raw chunk assembly",
        "Merge primitive gather", "Merge key dictionary gather", "Merge output batch assembly",
        "Dedup adjacent key and timestamp check", "Dedup delete filtering",
    },
    "Range evaluation": {"PromQL range evaluation"},
    "Series framing and repartition": {"Series framing and repartition"},
    "Scheduler and blocking I/O": {"Scheduler and blocking I/O"},
}

print("| Query | Arm | Total CPU ms | " + " | ".join(groups) + " |")
print("|---|---|" + "---:|" * (1 + len(groups)))
for query in (3, 11):
    for arm in ("control", "combined-original", "combined"):
        directory = root / (arm if archived else f"{base}-{arm}")
        counters = json.loads((directory / f"q{query:02d}-cpu-4.json").read_text())
        cpu = counters["cpu_usec"]["usage_usec"] / (1000 * len(counters["responses"]))
        path = (directory / f"q{query:02d}.svg.gz" if archived
                else root / f"{base}-{arm}-profile" / f"q{query:02d}.svg")
        profile = load_profile(path)
        samples = sum(profile.values())
        shares = [sum(weight for (category, _), weight in profile.items() if category in keys) / samples for keys in groups.values()]
        fields = [f"{cpu:.2f}", *(f"{cpu * share:.2f} ({share:.1%})" for share in shares)]
        print(f"| Q{query:02d} | {arm} | " + " | ".join(fields) + " |")
print()
print("Stage estimates apply exclusive flamegraph shares to CPU per request from a separate run.")
print("The estimates are CPU time across workers. Inlined work can fall under its caller.")
