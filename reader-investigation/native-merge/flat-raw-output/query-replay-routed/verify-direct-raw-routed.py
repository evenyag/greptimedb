"""Require representative queries to exercise the expected merge paths."""
import argparse
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("control", type=Path)
parser.add_argument("candidate", type=Path)
parser.add_argument("--dense", action="store_true")
args = parser.parse_args()
prefix = 'greptime_mito_columnar_read_count{type="'


def raw_counters(path):
    return {
        row.split('"', 2)[1]: float(row.rsplit(" ", 1)[1])
        for row in path.read_text().splitlines()
        if row.startswith(prefix + "raw_merge")
    }


for query in (5, 11):
    label = f"q{query:02d}-cold-800"
    deltas = {}
    for arm in (args.control, args.candidate):
        before = raw_counters(arm / f"{label}.before.prom")
        after = raw_counters(arm / f"{label}.after.prom")
        deltas[arm] = {key: val - before.get(key, 0) for key, val in after.items()}
    print(f"{label} raw-merge counter deltas {deltas}", flush=True)
    assert not deltas[args.control].get("raw_merge_rows", 0), deltas
    assert deltas[args.candidate].get("raw_merge_rows", 0) > 0, deltas
    dense_input_rows = deltas[args.candidate].get("raw_merge_dense_input_rows", 0)
    assert (dense_input_rows > 0) == args.dense, deltas
