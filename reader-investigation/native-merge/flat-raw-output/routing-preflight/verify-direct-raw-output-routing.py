"""Require each representative query to take the experimental path."""
from pathlib import Path
import sys

candidate_control, candidate_raw = sys.argv[1:]
metric = 'greptime_mito_columnar_read_count{type="raw_merge_rows"}'

def counter(path):
    return next((float(line.split()[-1]) for line in path.read_text().splitlines()
                 if line.startswith(metric + " ")), 0.0)

for query in (5, 11):
    name = f"q{query:02d}-cold-800"
    totals = {}
    for arm in (candidate_control, candidate_raw):
        before, after = (Path(arm) / f"{name}.{suffix}.prom" for suffix in ("before", "after"))
        totals[arm] = counter(after) - counter(before)
    assert totals[candidate_control] == 0 and totals[candidate_raw] > 0, (query, totals)
    print(f"Q{query:02d} direct raw merge emitted {totals[candidate_raw]:.0f} rows")
