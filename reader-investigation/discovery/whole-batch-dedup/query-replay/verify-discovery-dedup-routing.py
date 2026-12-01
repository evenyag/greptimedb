"""Verify raw merge and whole-batch dedup routing from query metric deltas."""
import json
from pathlib import Path
import sys
import tomllib


def count(path, kind):
    prefix = 'greptime_mito_columnar_read_count{type="' + kind + '"} '
    return next((int(line[len(prefix):]) for line in path.read_text().splitlines()
                 if line.startswith(prefix)), 0)


reference, bulk, combined = map(Path, sys.argv[1:])
launch = [json.loads((arm / "benchmark-launch.json").read_text())
          for arm in (reference, bulk, combined)]
assert launch[0]["binary"]["sha256"] != launch[1]["binary"]["sha256"], launch
assert launch[1]["binary"]["sha256"] == launch[2]["binary"]["sha256"], launch
expected = {**launch[1]["benchmark_flags"], "MITO_BENCH_DEDUP_DISCOVERY_BATCHES": "1"}
assert launch[0]["benchmark_flags"] == launch[1]["benchmark_flags"], launch
assert launch[2]["benchmark_flags"] == expected, launch

for arm in (reference, bulk, combined):
    query = tomllib.loads((arm / "query-controls.toml").read_text())
    assert query["query"]["parallelism"] == 4, arm
    mito = next(item["mito"] for item in query["region_engine"] if "mito" in item)
    assert mito["selector_result_cache_size"] == mito["range_result_cache_size"] == "0B", arm
    assert (arm / "db-data").resolve() == (reference / "db-data").resolve(), arm

for query in (5, 11):
    for arm, active in zip(sys.argv[1:], (False, False, True), strict=True):
        prefix = Path(arm) / f"q{query:02d}-cold-805"
        pre, post = (prefix.with_suffix(f".{side}.prom") for side in ("before", "after"))
        raw = count(post, "raw_merge_rows") - count(pre, "raw_merge_rows")
        skipped = count(post, "prepare_duplicate_batches") - count(pre, "prepare_duplicate_batches")
        assert raw > 0, (arm, query, raw)
        assert (skipped > 0) == active, (arm, query, skipped)
        print(f"Q{query:02d} {arm} emitted {raw} raw rows and skipped {skipped} duplicate index batches")
