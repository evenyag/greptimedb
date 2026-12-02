"""Compare total CPU and effective active cores across query implementations."""
import argparse
import json
from pathlib import Path
from statistics import mean

p = argparse.ArgumentParser()
p.add_argument("--narthex", default="control")
p.add_argument("--root", type=Path, default=Path(__file__).resolve().parent / "raw")
args = p.parse_args()
narthex = args.root / f"merge-disjoint-indexed-discovery-dedup-fast-path-reader-cost-{args.narthex}"
vm = args.root / "vm-all-query-cost"


def request_cost(directory, query):
    path = directory / f"q{query:02d}-cpu-4.json"
    data = json.loads(path.read_text())
    rows = data["responses"]
    assert len(rows) == 20 and all("error" not in row for row in rows), path
    return mean(row["ms"] for row in rows), data["cpu_usec"]["usage_usec"] / (1000 * len(rows))


print("| Query | Narthex warm wall | VM warm wall | Narthex CPU | VM CPU | Wall ratio | CPU ratio | Narthex CPU / wall | VM CPU / wall |")
print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
for query in range(1, 13):
    nw, nc = request_cost(narthex, query)
    vw, vc = request_cost(vm, query)
    values = (nw, vw, nc, vc, nw / vw, nc / vc, nc / nw, vc / vw)
    print(f"| Q{query:02d} | " + " | ".join(f"{value:.2f}" for value in values) + " |")
