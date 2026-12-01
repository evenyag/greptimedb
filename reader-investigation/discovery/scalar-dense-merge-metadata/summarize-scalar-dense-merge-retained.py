"""Validate exact output and activation before summarizing the retained-SST run."""
import argparse
import ast
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

parser = argparse.ArgumentParser()
parser.add_argument("log", type=Path)
parser.add_argument("inventory", type=Path)
args = parser.parse_args()
inventory = json.loads(args.inventory.read_text())
trials = defaultdict(list)
case_order = defaultdict(list)
for line in args.log.read_text().splitlines():
    if line.startswith("table "):
        _, table, _, arm = line.split()
        case_order[table].append(arm)
        index = len(case_order[table]) - 1
        continue
    parts = line.split(maxsplit=6)
    assert len(parts) == 7, line
    trial, rows, series, digest, time_ms, scalar_blocks, counters = parts
    io, stages = ast.literal_eval("(" + counters.replace("] [", "], [", 1) + ")")
    record = int(trial), int(rows), int(series), int(digest, 16), float(time_ms), int(scalar_blocks), io, stages
    trials[table, arm, index].append(record)

assert set(case_order) == set(inventory), case_order
stages_by_table = {}
print("| Table | Rows | Series | Scalar blocks per scan | Arrow warm median | Scalar warm median | Change |")
print("|---|---:|---:|---:|---:|---:|---:|")
for table, order in sorted(case_order.items()):
    assert order == ["arrow", "scalar", "scalar", "arrow"], order
    identity = set()
    measured = defaultdict(list)
    io_bytes = defaultdict(set)
    stages = defaultdict(list)
    for index, arm in enumerate(order):
        run = trials[table, arm, index]
        assert [record[0] for record in run] == list(range(7)), (table, arm, index)
        expected_blocks = inventory[table].get("eligible", 0) if arm == "scalar" else 0
        assert {record[5] for record in run} == {expected_blocks}, (table, arm, index, run)
        identity.add(run[0][1:4])
        assert {record[1:3] for record in run} == {run[0][1:3]}, (table, arm, index)
        measured[arm].extend(record[4] for record in run if record[0])
        io_bytes[arm].update(record[6][0] for record in run)
        stages[arm].extend(record[7] for record in run if record[0])
    assert len(identity) == 1, identity
    rows, series, digest = identity.pop()
    assert digest != 0 and rows > 0 and series > 0
    assert io_bytes["arrow"] == io_bytes["scalar"], io_bytes
    stages_by_table[table] = stages
    arrow = median(measured["arrow"])
    scalar = median(measured["scalar"])
    print(f"| {table} | {rows:,} | {series:,} | {inventory[table].get('eligible', 0):,} | "
          f"{arrow:.2f} | {scalar:.2f} | {(scalar / arrow - 1):+.2%} |")
print()
print("Times are in ms. Each arm has 12 timed scans and two exact verification scans.")
print("The digest covers keys, timestamps, nullable Float64 bits and series completion.")

print()
print("| Table | Path | Sample metadata | Payload fetch | Exact key decode | Sample decode |")
print("|---|---|---:|---:|---:|---:|")
for table, arms in sorted(stages_by_table.items()):
    for arm, records in arms.items():
        values = [median(record[index] for record in records) for index in range(4)]
        print(f"| {table} | {arm} | " + " | ".join(f"{value:.2f}" for value in values) + " |")
print()
print("Stage times are cumulative instrumented durations. They may overlap.")
