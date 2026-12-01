"""Attribute each captured CPU sample once to its deepest relevant operation."""
from bisect import bisect_right
from collections import Counter, defaultdict
from pathlib import Path
import re
import sys
from xml.etree import ElementTree as ET

INFERNO = "{http://github.com/jonhoo/inferno}"
CATEGORIES = [
    ("Zstd decode", r"ZSTD_decompress|zstd::.*decompress"),
    ("Dense sample codec", r"series_index::samples::codec::"),
    ("Sample page cache", r"PartArea.*cached_ranges|PagedCache.*fetch_inner"),
    ("Merge key dictionary gather", r"mito2::read::flat_merge::interleave_primary_key"),
    ("Merge primitive gather", r"mito2::read::flat_merge::gather_(primitive|null_free)_runs|arrow_select::interleave::interleave"),
    ("Merge output batch assembly", r"mito2::read::flat_merge::BatchBuilder.*build_record_batch"),
    ("Dedup adjacent key and timestamp check", r"mito2::read::flat_dedup::(distinct_flat_rows|adjacent_timestamps_are_distinct)|arrow_ord::partition::"),
    ("Dedup delete filtering", r"mito2::read::flat_dedup::maybe_filter_deleted"),
    ("Direct raw chunk assembly", r"flat_merge::raw_output::RawFloatOutput.*emit"),
    ("Direct raw cursor merge and dedup", r"flat_merge::raw_output::merge_raw_float"),
    ("Mito merge", r"mito2::read::flat_merge"),
    ("Mito dedup", r"mito2::read::flat_dedup"),
    ("Raw series adaptation", r"mito2::read::series_scan::raw::chunk"),
    ("Sample conversion", r"sample_(to_flat|page_to_flat)|filter_visibility"),
    ("Native aggregation", r"promql::.*(retain_aggregate|AggregateRuntime.*accumulate|FloatState.*update)"),
    ("PromQL range evaluation", r"promql::range_eval::"),
    ("IPC decode", r"ipc_pages::decode_batch"),
    ("Series index reads", r"series_index::columnar::reader|NarthexSeriesReader"),
    ("Sparse key conversion", r"mito_codec::row_converter::sparse|common_recordbatch::filter"),
    ("Query planning", r"create_physical_plan|promql.*planner|sql::parser|parse_expression"),
    ("Native frame pipeline", r"promql::native::execute|series_scan::raw::"),
    ("Scheduler and blocking I/O", r"tokio::runtime::scheduler|tokio::fs::|opendal::services::fs"),
    ("Other Narthex scan", r"series_index::samples::reader::"),
]
CATEGORIES = [(k, re.compile(p)) for k, p in CATEGORIES]

def profile(path, *, by_symbol=False):
    root = ET.parse(path)
    group = next(e for e in root.iter() if e.attrib.get("id") == "frames")
    depths = defaultdict(list)
    for frame in group:
        title, rect, *_ = frame
        x, width = [int(rect.attrib[INFERNO + key]) for key in ("x", "w")]
        name = title.text.rsplit(" (", 1)[0]
        depths[int(rect.attrib["y"])].append((x, x + width, name))
    counts = Counter()
    weights = {}
    previous = []
    for height, nodes in sorted(depths.items(), reverse=True):
        nodes.sort()
        starts = [item[0] for item in previous]
        new_previous = []
        for x, end, name in nodes:
            parent_at = bisect_right(starts, x) - 1
            parent = previous[parent_at] if parent_at >= 0 else None
            inherited = parent[3] if parent and parent[1] >= end else "Other"
            eligible = (
                (tag, pattern) for tag, pattern in CATEGORIES
                if (not tag.startswith("Merge primitive") or not name.startswith("arrow_select::")
                    or inherited in {"Merge output batch assembly", "Merge primitive gather"})
                and (not tag.startswith("Dedup adjacent") or not name.startswith("arrow_ord::")
                     or inherited in {"Mito dedup", "Dedup adjacent key and timestamp check"})
            )
            category = next((tag for tag, pattern in eligible if pattern.search(name)), inherited)
            key = (height, x)
            weights[key] = (end - x, (category, name) if by_symbol else category)
            if parent and parent[1] >= end:
                n, tag = weights[parent[2]]
                weights[parent[2]] = (n - (end - x), tag)
            new_previous.append((x, end, key, category))
        previous = new_previous
    for samples, tag in weights.values():
        assert samples >= 0
        counts[tag] += samples
    assert sum(counts.values()) == int(group.attrib["total_samples"])
    return counts

if __name__ == "__main__":
    files = list(map(Path, sys.argv[1:]))
    stats = [profile(path) for path in files]
    print("| Profile share | " + " | ".join(f"{p.parent.name.removeprefix('merge-disjoint-indexed-storage-')} {p.stem.upper()}" for p in files) + " |")
    print("|---|" + "---:|" * len(files))
    for tag in [k for k, _ in CATEGORIES] + ["Other"]:
        print(f"| {tag} | " + " | ".join(f"{c[tag]/sum(c.values()):.1%}" for c in stats) + " |")
