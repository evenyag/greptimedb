"""Scale Go CPU profile shares to the VictoriaMetrics cgroup request CPU."""
import argparse
import json
from pathlib import Path
from runpy import run_path
from statistics import mean

parser = argparse.ArgumentParser()
parser.add_argument("--root", type=Path, default=Path.cwd())
parser.add_argument("--classifier", type=Path, required=True)
args = parser.parse_args()
counts = run_path(str(args.classifier))["sample_counts"]
stages = ("Storage index search", "Sample decoding", "Other storage",
          "Rollup and aggregation", "Other PromQL", "Runtime allocation and scheduling")
print("| Query | Warm wall | Total CPU | " + " | ".join(stages) + " | Other |")
print("|---|" + "---:|" * (len(stages) + 3))
for q in range(1, 13):
    data = json.loads((args.root / "vm-all-query-cost" / f"q{q:02d}-cpu-4.json").read_text())
    responses = data["responses"]
    assert len(responses) == 20 and all("error" not in sample for sample in responses)
    cpu = data["cpu_usec"]["usage_usec"] / (1000 * len(responses))
    warm = mean(sample["ms"] for sample in responses)
    shares, _ = counts(args.root / "vm-all-query-pprof" / f"q{q:02d}.pb.gz")
    total = sum(shares.values())
    assert total > 0
    values = [warm, cpu, *(cpu * shares[stage] / total for stage in stages), cpu * shares["Other"] / total]
    print(f"| Q{q:02d} | " + " | ".join(f"{value:.2f}" for value in values) + " |")
