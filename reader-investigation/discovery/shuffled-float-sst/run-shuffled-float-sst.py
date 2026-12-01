import gzip
import json
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess

root = Path(__file__).resolve().parent
region, = (root / "value-sequences-constant-fixture/db-data/data/greptime/public").glob("*/*/data")
manifest = region / "manifest"
checkpoint_version = json.loads((manifest / "_last_checkpoint").read_bytes())["version"]
checkpoint, = manifest.glob(f"{checkpoint_version:020d}.checkpoint*")
payload = checkpoint.read_bytes()
if payload.startswith(b"\x1f\x8b"):
    payload = gzip.decompress(payload)
metadata = json.loads(payload)["checkpoint"]["metadata"]
files = json.loads((root / "flat-raw-merge-constant-files.json").read_bytes())
chosen = sorted((file for file in files if file["level"] == 1), key=lambda f: f["num_rows"])[:2]
assert len(chosen) == 2
free = shutil.disk_usage(root).free
assert free > 6 * sum(f["file_size"] for f in chosen) + (2 << 30)
work = root / "shuffled-float-sst-results"
work.mkdir()
meta = work / "region-metadata.json"
meta.write_text(json.dumps(metadata))
env = {k: v for k, v in os.environ.items() if not k.startswith("MITO_BENCH_")}
env.update(MITO_BENCH_CONTIGUOUS_PAYLOAD="1", MITO_BENCH_LINEAR_SAMPLE_VALUES="1",
           MITO_BENCH_PACKED_SAMPLE_SEQUENCES="1")
rows = []
for file in chosen:
    file_id = file["file_id"]
    before = work / f"{file_id}.json"
    before.write_text(json.dumps(file))
    observed = []
    for attempt, layout in enumerate(("xor", "shuffle", "shuffle", "xor")):
        pair_env = dict(env)
        if layout == "shuffle":
            pair_env["MITO_BENCH_SHUFFLED_SAMPLE_VALUES"] = "1"
        staging = work / f"{file_id}-{attempt}-{layout}"
        staging.mkdir()
        after = staging / "meta.json"
        result = subprocess.check_output([root / "shuffled-float-rewrite-sst", region, staging,
                                          before, meta, "blocks", after], env=pair_env, text=True)
        writer_ms, = [float(line.split()[1]) for line in result.splitlines() if line.startswith("writer_ms ")]
        shuffled_blocks, = [int(line.split()[1]) for line in result.splitlines() if line.startswith("shuffled_blocks ")]
        assert (shuffled_blocks > 0) == (layout == "shuffle"), (file_id, attempt, shuffled_blocks)
        saved = json.loads(after.read_text())
        assert all(saved[k] == file[k] for k in ("file_id", "num_rows", "time_range", "sequence", "level"))
        assert sum(p.stat().st_size for p in (staging / file_id).iterdir()) == saved["file_size"]
        scan = subprocess.check_output([root / "shuffled-float-scan", staging, after], env=env, text=True)
        samples = [line.split() for line in scan.splitlines()]
        assert len(samples) == 6 and all(int(s[1]) == file["num_rows"] for s in samples)
        observation = dict(layout=layout, bytes=saved["file_size"], writer_ms=writer_ms,
                           verified_blocks=int(samples[0][2]), shuffled_blocks=shuffled_blocks, digest=samples[0][3],
                           scan_ms=[float(sample[4]) for sample in samples[1:]])
        observed.append(observation)
        print(json.dumps({"file_id": file_id, **observation}), flush=True)
    assert len({(x["digest"], x["verified_blocks"]) for x in observed}) == 1
    for layout in ("xor", "shuffle"):
        samples = [x for x in observed if x["layout"] == layout]
        size, = {x["bytes"] for x in samples}
        rows.append(dict(file_id=file_id, rows=file["num_rows"], layout=layout, bytes=size,
                         writer_ms=median(x["writer_ms"] for x in samples),
                         scan_ms=median(ms for x in samples for ms in x["scan_ms"])))
(work / "summary.json").write_text(json.dumps(rows, indent=2))
