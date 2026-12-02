"""Scale exclusive profile samples to the cgroup CPU per warm request."""
import argparse
import json
from pathlib import Path
from runpy import run_path

parser = argparse.ArgumentParser()
parser.add_argument("--root", type=Path, default=Path.cwd())
parser.add_argument("--classifier", type=Path, required=True)
args = parser.parse_args()
profile = run_path(str(args.classifier))["profile"]
print("| Query | Arm | Total CPU ms | Range eval CPU ms | Grid output CPU ms | Rate batch CPU ms |")
print("|---|---|---:|---:|---:|---:|")
for query in (10, 11):
    for arm in ("control", "candidate"):
        path = args.root / f"merge-disjoint-indexed-discovery-dedup-fast-path-steady-{arm}"
        cpu = json.loads((path / f"q{query:02d}-cpu-4.json").read_text())
        request_cpu = cpu["cpu_usec"]["usage_usec"] / 1000 / len(cpu["responses"])
        svg = path / f"q{query:02d}.svg"
        counts = profile(svg if svg.exists() else svg.with_suffix(".svg.gz"))
        predicates = (
            lambda tag, symbol: tag == "PromQL range evaluation",
            lambda tag, symbol: "GridSeriesBuilder" in symbol and "push_single_float_rows" in symbol,
            lambda tag, symbol: any(name in symbol for name in ("extrapolated_rate_batch", "try_regular_rate_batch")),
        )
        values = [
            sum(weight for (tag, symbol), weight in counts.items() if matches(tag, symbol))
            * request_cpu / sum(counts.values())
            for matches in predicates
        ]
        print(f"| Q{query:02} | {arm} | {request_cpu:.2f} | " +
              " | ".join(f"{value:.2f}" for value in values) + " |")
