"""Check the scan digest and summarize untimed verification and repeat trials."""
from collections import defaultdict
from pathlib import Path
from statistics import median

results = defaultdict(lambda: defaultdict(list))
signatures = defaultdict(lambda: defaultdict(list))
counts = defaultdict(set)
table = arm = None
for line in Path("dense-cache-coalesce-extra-tables.log").read_text().splitlines():
    parts = line.split()
    match parts:
        case ["table", table_id, "arm", label]:
            table, arm = int(table_id), label
        case [trial, rows, series, digest, duration] if trial.isdecimal():
            assert table is not None and arm in ("control", "ordered")
            counts[table].add((int(rows), int(series)))
            if int(trial) == 0:
                signatures[table][arm].append(digest)
            else:
                results[table][arm].append(float(duration))

for table in (1037, 1040):
    (rows, series), = counts[table]
    assert all(len(signatures[table][arm]) == 2 for arm in ("control", "ordered"))
    digest, = set(signatures[table]["control"] + signatures[table]["ordered"])
    assert all(len(results[table][arm]) == 12 for arm in ("control", "ordered"))
    control = median(results[table]["control"])
    ordered = median(results[table]["ordered"])
    print(f"{table} {rows} rows, {series} series, {digest} exact digest")
    print(f"  median {control:.2f} → {ordered:.2f} ms ({(ordered/control-1):+.1%})")
