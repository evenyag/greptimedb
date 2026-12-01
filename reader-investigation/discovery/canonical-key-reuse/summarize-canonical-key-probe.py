"""Verify retained SST output and summarize the paired release-mode raw scans."""
from collections import defaultdict
import json
from pathlib import Path
import re
from statistics import geometric_mean, median
import sys

tables = (1036, 1126, 1037, 1040)
stage_pattern = re.compile(r"(\d+) (\d+) (\d+) ([0-9a-f]{16}) ([\d.]+) (\[.*?\]) (\[.*?\])")
header_pattern = re.compile(r"table (\d+) variant (control|reuse)")
groups = defaultdict(list)
trials = None
for line in Path(sys.argv[1]).read_text().splitlines():
    if header := header_pattern.fullmatch(line):
        table_text, variant = header.groups()
        trials = []
        groups[int(table_text), variant].append(trials)
    elif row := stage_pattern.fullmatch(line):
        assert trials is not None
        trial, rows, series, digest, ms, io, stages = row.groups()
        assert int(trial) == len(trials)
        trials.append((int(rows), int(series), digest, float(ms), json.loads(io), json.loads(stages)))

print("| Table | Rows | Series | Control warm ms | Reuse warm ms | Change |")
print("|---|---:|---:|---:|---:|---:|")
ratios = []
for table in tables:
    control, reuse = (groups[table, variant] for variant in ("control", "reuse"))
    assert len(control) == len(reuse) == 2, table
    assert all(len(run) == 7 for run in control + reuse), table
    rows, series, digest, _, io, _ = control[0][0]
    for run in control + reuse:
        assert run[0][:3] == (rows, series, digest), table
        assert all(row[:2] == (rows, series) and row[4] == io for row in run), table
    old, new = (median(row[3] for run in arm for row in run[1:]) for arm in (control, reuse))
    ratios.append(new / old)
    print(f"| {table} | {rows:,} | {series:,} | {old:.2f} | {new:.2f} | {new / old - 1:+.1%} |")
print(f"\nGeometric mean of per-table latency ratios {geometric_mean(ratios):.4f}.")
print("Each arm uses 12 timed scans after two exact output checks. I/O counters match.")
