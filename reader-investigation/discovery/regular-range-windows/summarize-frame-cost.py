"""Partition frame-related exclusive CPU samples by named leaf symbol."""
from collections import Counter
import json
from pathlib import Path
from runpy import run_path

root = Path(__file__).resolve().parent
profile = run_path(str(root.parent / "scan-fast-path-server" / "summarize-key-join-framing.py"))["profile"]
raw = root / "raw" / "merge-disjoint-indexed-discovery-dedup-fast-path-range-dual"
labels = ("Frame codec", "Routing and handoff", "Labels and allocation", "Vector match", "Other")
print("| Query | " + " | ".join(labels) + " |")
print("|---|---:|---:|---:|---:|---:|")
for query in (3, 7, 9, 10, 11):
    data = json.loads((raw / f"q{query:02d}-cpu-4.json").read_text())
    cpu = data["cpu_usec"]["usage_usec"] / 1000 / len(data["responses"])
    sample_counts = profile(raw / f"q{query:02d}.svg.gz")
    counts = Counter()
    for (group, symbol), weight in sample_counts.items():
        if group not in ("Native frame pipeline", "Series framing and repartition"):
            continue
        if any(name in symbol for name in ("SeriesFrameCursor", "SeriesFrameDecoder", "SequenceValidator",
                                            "decode_frame", "assemble_frame_batch", "RawTimestamps>::try_new")):
            label = labels[0]
        elif "series_repartition::" in symbol:
            label = labels[1]
        elif any(name in symbol for name in ("SeriesLabels", "series::Label", "Arc<str>", "malloc",
                                              "rallocx", "dallocx", "_rjem_")):
            label = labels[2]
        elif "vector_match::" in symbol:
            label = labels[3]
        else:
            label = labels[4]
        counts[label] += weight
    print(f"| Q{query:02d} | " + " | ".join(
        f"{cpu * counts[label] / sum(sample_counts.values()):.2f}" for label in labels) + " |")
