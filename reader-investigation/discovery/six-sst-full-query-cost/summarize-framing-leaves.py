"""Break down exclusive CPU samples attributed to native framing and routing."""
import json
import re
from collections import Counter
from pathlib import Path
from runpy import run_path

root = Path(__file__).resolve().parent
profile = run_path(str(root.parent / "scan-fast-path-server" / "summarize-key-join-framing.py"))["profile"]
raw = root / "raw" / "merge-disjoint-indexed-discovery-dedup-fast-path-reader-cost-candidate"
categories = {
    "Allocator": r"malloc|allocx|_rjem_|__rust_(?:alloc|dealloc|realloc)",
    "Labels": r"SeriesLabels|series::Label|Arc<str>",
    "Ownership map": r"btree.*series_repartition::OwnerKey",
    "Routing and handoff": r"series_repartition::",
    "Frame codec and checks": r"series::frame::|common_query::series_frame::|RawTimestamps>::try_new",
    "Native executor": r"promql::native::execute::",
}
stages = {"Series framing and repartition", "Native frame pipeline"}
headers = ["Query", *categories, "Other", "Total"]
print("| " + " | ".join(headers) + " |")
print("|---" + "|---:" * (len(headers) - 1) + "|")
for query in range(1, 13):
    name = f"q{query:02d}"
    workload = json.loads((raw / f"{name}-cpu-4.json").read_text())
    samples = profile(raw / f"{name}.svg.gz")
    ms_per_sample = workload["cpu_usec"]["usage_usec"] / 1000 / len(workload["responses"]) / sum(samples.values())
    grouped = Counter()
    for (stage, symbol), count in samples.items():
        if stage in stages:
            category = next((label for label, pattern in categories.items() if re.search(pattern, symbol)), "Other")
            grouped[category] += count
    times = [grouped[label] for label in headers[1:-1]] + [sum(grouped.values())]
    print(f"| {name.upper()} | " + " | ".join(f"{count * ms_per_sample:.2f}" for count in times) + " |")
