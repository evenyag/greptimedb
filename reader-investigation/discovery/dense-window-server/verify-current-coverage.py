"""Require exact per-query outputs before timing an optimization."""
import json
import sys
from pathlib import Path

def load(arm):
    rows = json.loads((Path(arm) / "coverage.json").read_text())
    assert len(rows) == 12 and all("error" not in row for row in rows), arm
    return [(row["keys"], row["value_digest"]) for row in rows]

reference = load(sys.argv[1])
for arm in sys.argv[2:]:
    assert load(arm) == reference, arm
