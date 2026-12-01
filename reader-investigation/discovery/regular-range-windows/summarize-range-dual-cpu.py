"""Scale exclusive profile samples to the cgroup CPU per warm request."""
import json
from pathlib import Path
from runpy import run_path

ROOT = Path(__file__).resolve().parent
profile = run_path(str(ROOT.parent / "scan-fast-path-server" / "summarize-key-join-framing.py"))["profile"]
print("| Query | Arm | Total CPU ms | Range eval CPU ms | Grid output CPU ms | Rate batch CPU ms |")
print("|---|---|---:|---:|---:|---:|")
for query in (3, 11):
    for arm in ("control", "dual"):
        path = ROOT / "raw" / f"merge-disjoint-indexed-discovery-dedup-fast-path-range-{arm}"
        cpu = json.loads((path / f"q{query:02d}-cpu-4.json").read_text())
        request_cpu = cpu["cpu_usec"]["usage_usec"] / 1000 / len(cpu["responses"])
        counts = profile(path / f"q{query:02d}.svg.gz")
        predicates = (
            lambda tag, symbol: tag == "PromQL range evaluation",
            lambda tag, symbol: "GridSeriesBuilder" in symbol and "push_single_float_rows" in symbol,
            lambda tag, symbol: "extrapolated_rate_batch" in symbol,
        )
        values = [
            sum(weight for (tag, symbol), weight in counts.items() if matches(tag, symbol))
            * request_cpu / sum(counts.values())
            for matches in predicates
        ]
        print(f"| Q{query:02} | {arm} | {request_cpu:.2f} | " +
              " | ".join(f"{value:.2f}" for value in values) + " |")
