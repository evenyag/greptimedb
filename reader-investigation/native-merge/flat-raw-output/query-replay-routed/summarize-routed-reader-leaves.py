"""Rank exclusive leaf symbols within the routed reader and merge categories."""
import argparse
from collections import Counter
from pathlib import Path
from runpy import run_path

parser = argparse.ArgumentParser()
parser.add_argument("profiles", nargs="+", type=Path)
args = parser.parse_args()

categorizer = Path(__file__).with_name("summarize-direct-raw-flamegraphs.py")
profile = run_path(str(categorizer))["profile"]
groups = {"Other Narthex scan", "Direct raw cursor merge and dedup", "Mito merge"}

print("| Profile | Category | Symbol | Share of CPU samples |")
print("|---|---|---|---:|")
for path in args.profiles:
    symbols = profile(path, by_symbol=True)
    total = sum(symbols.values())
    for (group, name), count in symbols.most_common():
        if group in groups and count / total >= 0.003:
            # Symbols can contain generic arguments and very long async types.
            name = name.replace("|", "&#124;")
            print(f"| {path.stem.upper()} | {group} | `{name}` | {count / total:.2%} |")
