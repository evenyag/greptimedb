"""Estimate named leaf costs from archived dense-sum server CPU profiles."""
from collections import Counter
import json
from pathlib import Path
from runpy import run_path

root = Path(__file__).resolve().parent
profile = run_path(str(root.parent / "scan-fast-path-server" / "summarize-key-join-framing.py"))["profile"]
path = root / "raw" / "merge-disjoint-indexed-discovery-dedup-fast-path-sum-candidate"
groups = {
    "Sample reader": ("Other Narthex scan",),
    "Range evaluation": ("PromQL range evaluation",),
    "Framing and routing": ("Series framing and repartition", "Native frame pipeline"),
    "Merge and dedup": ("Direct raw cursor merge and dedup", "Mito merge", "Mito dedup", "Direct raw chunk assembly",
                        "Merge key dictionary gather", "Merge primitive gather", "Merge output batch assembly",
                        "Dedup adjacent key and timestamp check", "Dedup delete filtering"),
    "Aggregation": ("Native aggregation",),
}
print("| Query | Total CPU | " + " | ".join(groups) + " | Sample stream loop | Block read |")
print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
for query in (10, 11):
    cpu = json.loads((path / f"q{query:02d}-cpu-4.json").read_text())
    request_cpu = cpu["cpu_usec"]["usage_usec"] / 1000 / len(cpu["responses"])
    counts = profile(path / f"q{query:02d}.svg.gz")
    conversion = request_cpu / sum(counts.values())
    stages = Counter()
    symbols = Counter()
    for (tag, symbol), count in counts.items():
        stages[tag] += count
        if tag != "Other Narthex scan":
            continue
        if "::read_for_merge::" in symbol:
            symbols["stream"] += count
        elif "::read_block::" in symbol:
            symbols["block"] += count
    values = [conversion * sum(stages[tag] for tag in tags) for tags in groups.values()]
    values.extend(conversion * symbols[tag] for tag in ("stream", "block"))
    print(f"| Q{query:02d} | {request_cpu:.2f} | " + " | ".join(f"{value:.2f}" for value in values) + " |")
