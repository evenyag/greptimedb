from collections import Counter
import gzip
from pathlib import Path
import re
from runpy import run_path
import sys

paths = [Path(arg) for arg in sys.argv[1:]]
sys.argv = sys.argv[:1]
parser = run_path("summarize-vm-cpu-profile.py")
fields, packed = (parser[name] for name in ("fields", "packed"))
groups = [
    ("merge/dedup", r"/netstorage\.mergeSortBlocks|/storage\.DeduplicateSamples"),
    ("block decompression/decoding", r"/storage\.\(\*Block\)\.UnmarshalData|/encoding\..*(Unmarshal|Decompress)"),
    ("other unpack/read", r"/netstorage\..*(unpackTo|unpackWork).*|/storage\..*MustReadBlock"),
]
groups = [(name, re.compile(pattern)) for name, pattern in groups]
print("| Profile | Merge/dedup | Block decoding | Other unpack/read |")
print("|---|---:|---:|---:|")
for path in paths:
    profile = fields(gzip.decompress(path.read_bytes()))
    names = [name.decode() for name in profile[6]]
    sample_types = [names[fields(record)[1][0]] for record in profile[1]]
    selected = sample_types.index("cpu")
    functions = {record[1][0]: names[record[2][0]] for record in map(fields, profile[5])}
    locations = {record[1][0]: [functions.get(line[1][0], "") for line in map(fields, record[4]) if line[1]]
                 for record in map(fields, profile[4])}
    counts = Counter()
    for sample in map(fields, profile[2]):
        frames = [frame for location in packed(sample[1]) for frame in locations[location]]
        cpu = packed(sample[2])[selected]
        category = next((tag for tag, pattern in groups if any(pattern.search(frame) for frame in frames)), "other")
        counts[category] += cpu
    total = sum(counts.values())
    assert total
    print(f"| {path.name} | " + " | ".join(f"{counts[name]/total:.2%}" for name, _ in groups) + " |")
