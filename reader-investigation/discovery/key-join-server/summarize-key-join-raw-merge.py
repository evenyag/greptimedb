"""Break down the storage raw-merge category using exclusive profile leaves."""
from collections import Counter
import json
from pathlib import Path
import re
from runpy import run_path
import sys

ROOT = Path(__file__).resolve().parent
load_profile = run_path(str(ROOT / "summarize-key-join-framing.py"))["profile"]
MERGE_TAGS = {
    "Mito merge",
    "Mito dedup",
    "Direct raw cursor merge and dedup",
    "Direct raw chunk assembly",
    "Merge primitive gather",
    "Merge key dictionary gather",
    "Merge output batch assembly",
    "Dedup adjacent key and timestamp check",
    "Dedup delete filtering",
}
BUCKETS = (
    ("Output assembly", r"RawFloatOutput|RawTimestamps>::try_new|PrimitiveBuilder.*finish"),
    ("Winner heap and key comparisons", r"WinnerTree|BinaryHeap|RowCursor|SortKeys|MergeAlgo|compare_primary_keys"),
    ("Allocation, release and memory accounting", r"malloc|ralloc|dalloc|::alloc::|RawVec|jem_|drop_(?:in_place|glue|slow)|MemoryPool|bytes::Bytes as"),
    ("Raw merge loop", r"AsyncStream.*raw_output::merge_raw_float"),
    ("Prepared source and advancement", r"ColumnarPreparedSource|raw_output::advance|RawInput.*sort_columns"),
)
BUCKETS = [(name, re.compile(pattern)) for name, pattern in BUCKETS]

print("| Query | " + " | ".join(name for name, _ in BUCKETS) + " | Other merge | Total merge |")
print("|---|" + "---:|" * (len(BUCKETS) + 2))
for profile_dir, counter_dir in [(Path(sys.argv[1]), Path(sys.argv[2]))]:
    for query in (3, 11):
        sampled = load_profile(profile_dir / f"q{query:02d}.svg")
        clock = json.loads((counter_dir / f"q{query:02d}-cpu-4.json").read_text())
        cpu = clock["cpu_usec"]["usage_usec"] / (1000 * len(clock["responses"]))
        total = sum(sampled.values())
        counts = Counter()
        for (tag, symbol), samples in sampled.items():
            if tag in MERGE_TAGS:
                label = next((name for name, pattern in BUCKETS if pattern.search(symbol)), "Other merge")
                counts[label] += samples
        numbers = [counts[key] * cpu / total for key, _ in BUCKETS]
        numbers.extend((counts["Other merge"] * cpu / total, sum(counts.values()) * cpu / total))
        print(f"| Q{query:02d} | " + " | ".join(f"{number:.2f}" for number in numbers) + " |")
