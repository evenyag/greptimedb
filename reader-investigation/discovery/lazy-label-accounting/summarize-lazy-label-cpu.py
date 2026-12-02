"""Estimate warm CPU per request spent in label materialization and its callers."""
import argparse
import gzip
import json
from pathlib import Path
from xml.etree import ElementTree

NS = "{http://github.com/jonhoo/inferno}"
BASE = "merge-disjoint-indexed-discovery-dedup-fast-path"


def sample_shares(path):
    if not path.exists():
        path = path.with_suffix(".svg.gz")
    if path.suffix == ".gz":
        with gzip.open(path, "rb") as file:
            root = ElementTree.parse(file)
    else:
        root = ElementTree.parse(path)
    graph = next(node for node in root.iter() if node.get("id") == "frames")
    total = int(graph.attrib["total_samples"])
    by_depth = {}
    for frame in graph:
        title, rect, *_ = frame
        name = title.text.rsplit(" (", 1)[0]
        if "SeriesLabels>::tags::" in name and " as core::ops::function::FnMut" in name:
            start = int(rect.attrib[NS + "x"])
            end = start + int(rect.attrib[NS + "w"])
            by_depth.setdefault("tag closure", []).append((start, end))
        if "SeriesLabels>::tag_bytes" in name:
            start = int(rect.attrib[NS + "x"])
            end = start + int(rect.attrib[NS + "w"])
            by_depth.setdefault("borrowed sizing", []).append((start, end))
    shares = {}
    for label, ranges in by_depth.items():
        # A nested occurrence of a symbol covers some samples already in its ancestor.
        end = count = 0
        for start, stop in sorted(ranges):
            count += max(0, stop - max(start, end))
            end = max(end, stop)
        shares[label] = count / total
    return shares


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--arms", nargs="+", default=["label-control", "label-candidate"])
    args = parser.parse_args()
    print("| Query | Arm | Total CPU ms | Tag materialization closure CPU ms | Borrowed sizing CPU ms |")
    print("|---|---|---:|---:|---:|")
    for q in (7, 9, 10, 11):
        for arm in args.arms:
            path = args.root / f"{BASE}-{arm}"
            data = json.loads((path / f"q{q:02d}-cpu-4.json").read_text())
            assert len(data["responses"]) == 20, path
            cpu = data["cpu_usec"]["usage_usec"] / (1000 * len(data["responses"]))
            shares = sample_shares(path / f"q{q:02d}.svg")
            costs = [cpu * shares.get(label, 0.0) for label in ("tag closure", "borrowed sizing")]
            print(f"| Q{q:02d} | {arm} | {cpu:.2f} | {costs[0]:.2f} | {costs[1]:.2f} |")


if __name__ == "__main__":
    main()
