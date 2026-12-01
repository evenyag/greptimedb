"""Recode all dense SST sequences in an independent clone of the fully recoded fixture."""
import json
import os
import re
import shutil
import subprocess
import tempfile
import sys
import time
from pathlib import Path

root = Path(__file__).resolve().parent
mode, = sys.argv[1:]
assert mode in ("constant", "packed")
partial = root / "value-codecs-full-fixture/db-data"
parent = root / f"value-sequences-{mode}-fixture"
target = parent / "db-data"
manifest_input, = partial.glob("data/greptime/public/*/*/data/manifest")
manifest_relative = manifest_input.relative_to(partial)
region = manifest_input.parent
files = {item["file_id"]: item for item in json.loads((root / "native-stream-merge-codec-files.json").read_text())}
files.update({item["file_id"]: item for item in json.loads((partial.parent / "recoded-files.json").read_text())})
remaining = sorted(
    (item for item in files.values() if item["level"] == 1),
    key=lambda item: item["num_rows"],
)
assert len(remaining) == 6 and all(item["sequence"] for item in remaining)
wal = sum(p.stat().st_size for p in (partial / "wal").rglob("*") if p.is_file())
assert shutil.disk_usage(root).free > wal + sum(f["file_size"] for f in remaining) + 850 * 1024**2
assert not target.exists()
parent.mkdir(exist_ok=True)
partial_region = (partial / manifest_relative).parent
sst_dir = re.compile(r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")

def copy_file(src, dest):
    path = Path(src)
    if ((path.parent.parent == partial_region and sst_dir.fullmatch(path.parent.name))
        or (path.parent == partial_region and path.suffix in (".parquet", ".series", ".samples"))):
        return os.link(src, dest)
    return shutil.copy2(src, dest)

env = {k: v for k, v in os.environ.items() if not k.startswith("MITO_BENCH_")}
env.update(MITO_BENCH_CONTIGUOUS_PAYLOAD="1", MITO_BENCH_LZ4_SAMPLE_VALUES="1",
           MITO_BENCH_LINEAR_SAMPLE_VALUES="1")
flag = ("MITO_BENCH_REWRITE_CONSTANT_SEQUENCE" if mode == "constant"
        else "MITO_BENCH_PACKED_SAMPLE_SEQUENCES")
env[flag] = "1"
metadata = root / "sample-codecs-pair-large/region.json"
with tempfile.TemporaryDirectory(dir=parent) as work_name:
    work = Path(work_name)
    db = work / "db-data"
    shutil.copytree(partial, db, copy_function=copy_file)
    manifest = db / manifest_relative
    replacements = []
    for item in remaining:
        file_id = item["file_id"]
        source = work / "source.json"
        result = work / "result.json"
        source.write_text(json.dumps(item))
        stage = work / "staging"
        stage.mkdir(exist_ok=True)
        start = time.monotonic()
        subprocess.run([str(root / "packed-sequence-rewrite"), str(region), str(stage),
                        str(source), str(metadata), "blocks", str(result)], env=env, check=True)
        candidate = json.loads(result.read_text())
        for k in ("file_id", "num_rows", "num_series", "time_range", "level", "sequence"):
            assert item[k] == candidate[k], (file_id, k)
        replacement = stage / file_id
        assert sum(p.stat().st_size for p in replacement.iterdir()) == candidate["file_size"]
        linked_old = work / f"old-{file_id}"
        (manifest.parent / file_id).rename(linked_old)
        replacement.rename(manifest.parent / file_id)
        replacements.append(candidate)
        print(file_id, item["num_rows"], item["file_size"], candidate["file_size"],
              round(time.monotonic() - start, 2), flush=True)
    versions = [int(p.name.split(".", 1)[0]) for p in manifest.iterdir()
                if p.name.split(".", 1)[0].isdigit()]
    edit = {"files_to_add": replacements, "files_to_remove": [], "timestamp_ms": time.time_ns() // 1_000_000,
            "compaction_time_window": None, "flushed_entry_id": None, "flushed_sequence": None}
    with (manifest / f"{max(versions) + 1:020d}.json").open("x") as output:
        json.dump({"actions": [{"Edit": edit}]}, output)
    (parent / "recoded-files.json").write_text(json.dumps(replacements, indent=2))
    # Use the group directory to verify the sequence encoding across every dense block
    # before exposing the fixture to the server.
    report = subprocess.check_output([sys.executable, str(root / "measure-dense-sst-space.py"),
                                      str(manifest.parent)])
    storage = json.loads(report)
    totals = storage["totals"]
    sequence_codecs = {codec: size for codec, size in storage["stored_bytes_by_codec"].items()
                       if codec.startswith("sequence/")}
    if mode == "constant":
        assert sequence_codecs == {"sequence/3/0": 8 * totals["blocks"]}, sequence_codecs
    else:
        assert any(codec.startswith("sequence/10/") for codec in sequence_codecs), sequence_codecs
    (parent / "storage.json").write_bytes(report)
    db.rename(target)
