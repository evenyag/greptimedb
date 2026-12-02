"""Summarize the paired nightly replays in both run orders."""
import argparse
import json
import math
from pathlib import Path
from statistics import geometric_mean, mean, median

BASE = "merge-disjoint-indexed-discovery-dedup-fast-path"
ROLES = ("raw-chain-cost-control", "raw-chain-cost-candidate")


def observations(root, role, order, queries):
    path = root / f"{BASE}-{role}{order}" / "queries.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    assert sorted(row["query"] for row in rows) == queries, path
    for row in rows:
        assert row["filesystem_cache"] == "not evicted; process-cold", path
        assert len(row["hot"]) == 10, (path, row["query"])
        assert all(math.isfinite(sample["ms"]) for sample in (row["cold"], *row["hot"])), path
    return {row["query"]: row for row in rows}


def metrics(rows):
    warm = sorted(sample["ms"] for row in rows for sample in row["hot"])
    return mean(row["cold"]["ms"] for row in rows), mean(warm), median(warm), warm[math.ceil(len(warm) * 0.95) - 1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--queries", type=int, nargs="+", default=[3, 11])
    parser.add_argument("--full", "--repeat", action="store_true")
    args = parser.parse_args()
    queries = sorted(set(args.queries))
    suffixes = ("-repeat", "-repeat-reverse") if args.full else ("", "-reverse")
    arms = {role: [observations(args.root, role, order, queries) for order in suffixes]
            for role in ROLES}
    ratios = []
    print("| Query | Control first / warm mean | Candidate first / warm mean | Control warm p50 / p95 | Candidate warm p50 / p95 | Candidate / control warm mean |")
    print("|---|---:|---:|---:|---:|---:|")
    for query in queries:
        control, candidate = (metrics([order[query] for order in arms[role]]) for role in ROLES)
        ratio = candidate[1] / control[1]
        ratios.append(ratio)
        cells = [" / ".join(f"{v:.2f}" for v in values)
                 for values in (control[:2], candidate[:2], control[2:], candidate[2:])]
        order_ratios = [mean(s["ms"] for s in new[query]["hot"]) / mean(s["ms"] for s in old[query]["hot"])
                        for old, new in zip(*(arms[role] for role in ROLES))]
        print(f"| Q{query:02} | " + " | ".join(cells) +
              f" | {ratio:.3f}× ({order_ratios[0]:.3f}×, {order_ratios[1]:.3f}×) |")
    print(f"\nGeometric-mean warm ratio over {len(queries)} queries is {geometric_mean(ratios):.3f}×.")


if __name__ == "__main__":
    main()
