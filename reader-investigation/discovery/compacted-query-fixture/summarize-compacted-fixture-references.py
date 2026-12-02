"""Compare fresh-process and warm latency from matched two-order observations."""
import json
from pathlib import Path
from statistics import geometric_mean, mean

root = Path(__file__).resolve().parent / "raw"
arms = {
    "Narthex control": ("merge-disjoint-indexed-discovery-dedup-fast-path-sum-original-copy",
                         "merge-disjoint-indexed-discovery-dedup-fast-path-sum-original-copy-reverse"),
    "Narthex compacted": ("merge-disjoint-indexed-discovery-dedup-fast-path-sum-compacted-copy",
                       "merge-disjoint-indexed-discovery-dedup-fast-path-sum-compacted-copy-reverse"),
    "Parquet": tuple(f"parquet-on-compacted-fixture-reference-{order}" for order in ("forward", "reverse")),
    "VictoriaMetrics": tuple(f"vm-compacted-fixture-reference-{order}" for order in ("forward", "reverse")),
}
all_rows = {}
for arm, directories in arms.items():
    by_query = {query: [] for query in range(1, 13)}
    for directory in directories:
        rows = [json.loads(line) for line in (root / directory / "queries.jsonl").read_text().splitlines()]
        assert sorted(row["query"] for row in rows) == list(by_query), directory
        for row in rows:
            assert len(row["hot"]) == 10, directory
            assert all("error" not in sample for sample in (row["cold"], *row["hot"])), directory
            by_query[row["query"]].append(row)
    all_rows[arm] = {
        query: (mean(row["cold"]["ms"] for row in rows),
                mean(sample["ms"] for row in rows for sample in row["hot"]))
        for query, rows in by_query.items()
    }

print("| Query | " + " | ".join(arms) + " |")
print("|---|---:|---:|---:|---:|")
for query in range(1, 13):
    cells = [" / ".join(f"{value:.2f}" for value in all_rows[arm][query]) for arm in arms]
    print(f"| Q{query:02} | " + " | ".join(cells) + " |")

print()
candidate = all_rows["Narthex compacted"]
for arm in ("Narthex control", "Parquet", "VictoriaMetrics"):
    reference = all_rows[arm]
    first, warm = [geometric_mean(candidate[query][i] / reference[query][i] for query in candidate)
                   for i in (0, 1)]
    wins = sum(candidate[query][1] < reference[query][1] for query in candidate)
    print(f"- Narthex compacted / {arm} is {first:.3f}× first and {warm:.3f}× warm, with lower warm means on {wins}/12.")
