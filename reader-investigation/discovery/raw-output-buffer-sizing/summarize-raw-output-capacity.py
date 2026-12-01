"""Report process RSS alongside the exact-output-verified latency comparison."""
from collections import defaultdict
from pathlib import Path
import re
from statistics import median
import subprocess
import sys

log = Path(sys.argv[1])
subprocess.run([sys.executable, "summarize-canonical-key-probe.py", log], check=True)
rss = defaultdict(list)
current = None
for line in log.read_text().splitlines():
    if label := re.fullmatch(r"table (\d+) variant (control|reuse)", line):
        current = label.groups()
    elif observation := re.fullmatch(r"peak_rss_kib (\d+)", line):
        assert current is not None
        rss[current].append(int(observation[1]))
        current = None
assert current is None
print("\n| Table | Control peak RSS MiB | Hint peak RSS MiB |")
print("|---|---:|---:|")
for table in ("1036", "1126", "1037", "1040"):
    old, new = (rss[table, label] for label in ("control", "reuse"))
    assert len(old) == len(new) == 2
    print(f"| {table} | {median(old)/1024:.2f} | {median(new)/1024:.2f} |")
