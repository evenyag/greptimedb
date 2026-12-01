"""Rewrite and scan one retained SST through the production dense sequence codec."""
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import tempfile
import time

root = Path(__file__).resolve().parent
fixture = root / "value-codecs-full-fixture"
region, = (fixture / "db-data").glob("data/greptime/public/*/*/data")
files = {meta["file_id"]: meta for meta in json.loads((root / "native-stream-merge-codec-files.json").read_text())}
files.update({meta["file_id"]: meta for meta in json.loads((fixture / "recoded-files.json").read_text())})
source = min((meta for meta in files.values() if meta["level"] == 1), key=lambda meta: meta["num_rows"])
assert source["num_rows"] == 10_000_000
assert shutil.disk_usage(root).free > 3 * source["file_size"] + (1 << 30)
identity_fields = ("file_id", "num_rows", "num_series", "time_range", "level", "sequence")
base_env = {key: value for key, value in os.environ.items() if not key.startswith("MITO_BENCH_")}
write_env = dict(base_env, MITO_BENCH_CONTIGUOUS_PAYLOAD="1",
                 MITO_BENCH_LZ4_SAMPLE_VALUES="1", MITO_BENCH_LINEAR_SAMPLE_VALUES="1")
read_env = dict(base_env, MITO_BENCH_BORROW_PREFETCHED_COLUMNS="1",
                MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS="1")
metadata = root / "sample-codecs-pair-large/region.json"
with tempfile.TemporaryDirectory(dir=root, prefix="packed-sequence-sst-") as name:
    work = Path(name)
    input_meta = work / "source.json"
    input_meta.write_text(json.dumps(source))
    results = {}
    for mode in ("control", "packed"):
        target = work / mode
        target.mkdir()
        output_meta = work / f"{mode}.json"
        env = dict(write_env)
        if mode == "packed":
            env["MITO_BENCH_PACKED_SAMPLE_SEQUENCES"] = "1"
        start = time.monotonic()
        subprocess.run([root / "packed-sequence-rewrite", region, target, input_meta, metadata,
                        "blocks", output_meta], env=env, check=True)
        elapsed = time.monotonic() - start
        output = json.loads(output_meta.read_text())
        assert all(source[field] == output[field] for field in identity_fields)
        assert sum(part.stat().st_size for part in (target / source["file_id"]).iterdir()) == output["file_size"]
        results[mode] = {"write_seconds": elapsed, "file_size": output["file_size"], "scans": []}
        print(json.dumps({"mode": mode, "write_seconds": elapsed, "file_size": output["file_size"]}), flush=True)
    digest = None
    for mode in ("control", "packed", "packed", "control"):
        result = json.loads(subprocess.check_output(
            [root / "packed-sequence-scan", work / mode, work / f"{mode}.json", "1036"], env=read_env,
        ))
        trials, actual_digest = result
        assert len(trials) == 12 and len({rows for _, rows in trials}) == 1 and trials[0][1] > 0
        if digest is None:
            digest = actual_digest
        assert actual_digest == digest
        results[mode]["scans"].append(trials)
    for mode, result in results.items():
        result["warm_median_us"] = statistics.median(time_us for trial in result["scans"] for time_us, _ in trial[2:])
        print(json.dumps({"mode": mode, "digest": digest, **result}), flush=True)
