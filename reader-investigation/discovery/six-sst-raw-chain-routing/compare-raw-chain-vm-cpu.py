"""Compare the candidate and cache-disabled VM on matching CPU trial workloads."""
import argparse
import json
from pathlib import Path
from statistics import geometric_mean, mean


def costs(directory, query):
    data = json.loads((directory / f"q{query:02d}-cpu-4.json").read_text())
    responses = data["responses"]
    assert len(responses) == 20 and all("error" not in response for response in responses)
    return mean(row["ms"] for row in responses), data["cpu_usec"]["usage_usec"] / 20_000


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("narthex", type=Path)
    parser.add_argument("vm", type=Path)
    args = parser.parse_args()
    print("| Query | Narthex warm wall | VM warm wall | Narthex CPU | VM CPU | Wall ratio | CPU ratio |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    wall_ratios, cpu_ratios = [], []
    for query in range(1, 13):
        nw, nc = costs(args.narthex, query)
        vw, vc = costs(args.vm, query)
        wall_ratios.append(nw / vw)
        cpu_ratios.append(nc / vc)
        cells = (nw, vw, nc, vc, wall_ratios[-1], cpu_ratios[-1])
        print(f"| Q{query:02d} | " + " | ".join(f"{value:.2f}" for value in cells) + " |")
    print(f"\nGeometric mean of the Narthex / VM ratios is {geometric_mean(wall_ratios):.2f}× wall "
          f"and {geometric_mean(cpu_ratios):.2f}× CPU across all 12 queries.")
    print("\nTimes are milliseconds per request. The two engines were measured in independent trials "
          "with result caches disabled, using 20 sequential warm requests per query.")


if __name__ == "__main__":
    main()
