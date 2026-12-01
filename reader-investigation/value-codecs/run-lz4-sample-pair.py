"""Rewrite one immutable dense SST with each codec and compare actual Mito readers."""
import argparse
import gzip
import json
import os
import shutil
import subprocess
import time
from pathlib import Path

args_parser = argparse.ArgumentParser()
args_parser.add_argument("--file-id")
args_parser.add_argument("--work-name", default="sample-codecs-pair")
args_parser.add_argument("--discard-output", action="store_true")
args = args_parser.parse_args()

root = Path(__file__).resolve().parent
region, = (root / "mixed-index-coverage/db-data").glob("data/greptime/public/*/*/data")
manifest = region / "manifest"


def read(path):
    return json.loads(gzip.decompress(path.read_bytes()) if path.suffix==".gz" else path.read_bytes())

def inventory(manifest):
    last=read(manifest/"_last_checkpoint")
    checkpoint=next(path for path in manifest.glob(f"{last['version']:020d}.checkpoint*"))
    catalog=read(checkpoint)["checkpoint"]
    active=catalog["files"].copy()
    version=last["version"]
    for delta in sorted(manifest.glob("[0-9]*.json*")):
        number=int(delta.name.split(".",1)[0])
        if number <=version: continue
        for entry in read(delta)["actions"]:
            if "Change" in entry:
                catalog["metadata"]=entry["Change"]["metadata"]
            edit=entry.get("Edit",{})
            for remove in edit.get("files_to_remove",[]):
                active.pop(remove["file_id"],None)
            for add in edit.get("files_to_add",[]):
                active[add["file_id"]]=add
        version=number
    return catalog,active,version

catalog, files, _ = inventory(manifest)
targets = [f for f in files.values() if f["level"] == 1]
fixture = (next(file for file in targets if file["file_id"] == args.file_id)
           if args.file_id else min(targets, key=lambda f: f["file_size"]))
assert shutil.disk_usage(root).free > 1.2 * fixture["file_size"] + 96 * 1024**2
work = root / args.work_name
work.mkdir()
meta = work / "region.json"
meta.write_text(json.dumps(catalog["metadata"]))
source = work / "source.json"
source.write_text(json.dumps(fixture))
env = {k: v for k, v in os.environ.items() if not k.startswith("MITO_BENCH_")}
env["MITO_BENCH_CONTIGUOUS_PAYLOAD"] = "1"
q05_ids = dict(line.split() for line in (root / "q05-probe-series-ids.txt").read_text().splitlines())
scans = [(str(table), table, None) for table in (1036, 1037, 1040)]
scans.extend((f"1036-{name}", 1036, ids) for name, ids in q05_ids.items())
for mode in ("zstd", "lz4hc", "linear-lz4hc"):
    staging = work / mode
    staging.mkdir()
    output = work / f"{mode}.json"
    codec_env = env.copy()
    if mode != "zstd":
        codec_env["MITO_BENCH_LZ4_SAMPLE_VALUES"] = "1"
    if mode == "linear-lz4hc":
        codec_env["MITO_BENCH_LINEAR_SAMPLE_VALUES"] = "1"

    start = time.monotonic()
    subprocess.run([str(root / "sample-codecs-combined-rewrite"), str(region), str(staging),
                    str(source), str(meta), "blocks", str(output)], env=codec_env, check=True)
    rewritten = json.loads(output.read_text())
    for key in ("file_id", "num_rows", "num_series", "time_range", "level", "sequence"):
        assert rewritten[key] == fixture[key], key
    print(mode, fixture["file_id"], rewritten["num_rows"], rewritten["file_size"],
          round(time.monotonic() - start, 3), flush=True)
    for label, table_id, ids in scans:
        scan_env = env.copy()
        if ids is not None:
            scan_env["MITO_BENCH_COARSE_SERIES_IDS"] = ids
        with (work / f"{label}-{mode}.json").open("w") as output:
            subprocess.run([str(root / "sample-codecs-combined-scan"), str(staging),
                            str(work / f"{mode}.json"), str(table_id)], env=scan_env,
                           stdout=output, check=True)
    # The control is a newly written temporary duplicate. Keep timings and metadata.
    if mode != "linear-lz4hc" or args.discard_output:
        shutil.rmtree(staging)

for label, _, _ in scans:
    pair = [json.loads((work / f"{label}-{mode}.json").read_text()) for mode in ("zstd", "lz4hc", "linear-lz4hc")]
    assert pair[0][1] == pair[1][1] == pair[2][1], label
    assert pair[0][0][0][1] == pair[1][0][0][1] == pair[2][0][0][1] > 0, label
    print(label, "verified", pair[0][0][0][1], f"{pair[0][1]:016x}", flush=True)
