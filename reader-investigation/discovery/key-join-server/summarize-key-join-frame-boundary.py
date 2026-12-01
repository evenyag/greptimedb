"""Quantify disjoint frame operations on sampled stacks."""
from bisect import bisect_right
from collections import Counter, defaultdict
from pathlib import Path
import sys
from xml.etree import ElementTree as ET

INFERNO = "{http://github.com/jonhoo/inferno}"
CATEGORIES = (
    "Input frame cursor",
    "Raw frame decoder",
    "Region output frame cursor",
    "Other frame cursor",
)

def summarize(path):
    root = ET.parse(path)
    group = next(frame for frame in root.iter() if frame.get("id") == "frames")
    depths = defaultdict(list)
    for frame in group:
        title, rect, *_ = frame
        start = int(rect.get(INFERNO + "x"))
        width = int(rect.get(INFERNO + "w"))
        depths[int(rect.get("y"))].append((start, start + width, title.text.rsplit(" (", 1)[0]))
    previous = []
    counts = Counter()
    for nodes in (nodes for _, nodes in sorted(depths.items(), reverse=True)):
        starts = [item[0] for item in previous]
        current = []
        for start, end, name in sorted(nodes):
            parent_index = bisect_right(starts, start) - 1
            parent = previous[parent_index] if parent_index >= 0 else None
            parent_state = parent[3] if parent and parent[1] >= end else (False, False)
            in_unpack, in_region_output = parent_state
            in_unpack |= "series_frame::UnpackStream as" in name
            in_region_output |= "series_repartition::PackedHandoffStream as" in name
            category = parent[2] if parent and parent[1] >= end else ""
            if "SeriesFrameDecoder>::decode_raw" in name:
                category = CATEGORIES[1]
            if "SeriesFrameCursor>::" in name:
                category = (CATEGORIES[2] if in_region_output
                            else CATEGORIES[0] if in_unpack
                            else CATEGORIES[3])
            if parent and parent[1] >= end:
                counts[parent[2]] -= end - start
            counts[category] += end - start
            current.append((start, end, category, (in_unpack, in_region_output)))
        previous = current
    total = int(group.get("total_samples"))
    assert sum(counts.values()) == total and min(counts.values()) >= 0
    return [counts[key] / total for key in CATEGORIES]

print("| Query | " + " | ".join(CATEGORIES) + " |")
print("|---|" + "---:|" * len(CATEGORIES))
for filename in sys.argv[1:]:
    path = Path(filename)
    print(f"| {path.stem.upper()} | " + " | ".join(f"{share:.2%}" for share in summarize(path)) + " |")
