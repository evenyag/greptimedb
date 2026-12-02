"""Compact a dedicated copy of the fixed query fixture."""
import json
from pathlib import Path
import socket
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

import tomlkit

root = Path(__file__).resolve().parent
work = root / "dense-sum-compacted-query-fixture"
data = work / "db-data"
assert data.is_dir() and not data.is_symlink()
assert work.resolve().parent == root
region = data / "data/greptime/public/1024/1024_0000000000/data"
assert region.is_dir()
config = tomlkit.parse(
    (root / "merge-disjoint-indexed-discovery-dedup-fast-path-sum-candidate/effective-config.toml").read_text()
)
config["storage"]["data_home"] = str(data)
config["storage"]["copy_root"] = str(data / "copy")
config["wal"]["dir"] = str(data / "wal")
config["logging"]["dir"] = str(work / "logs")
for section, key, port in (
    ("http", "addr", 14820),
    ("grpc", "bind_addr", 14821),
    ("mysql", "addr", 14822),
    ("postgres", "addr", 14823),
):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", port))
    config[section][key] = f"127.0.0.1:{port}"
config_path = work / "effective-config.toml"
config_path.write_text(tomlkit.dumps(config))

def manifest_snapshot():
    result = {}
    for path in sorted(region.glob("*/manifest.json")):
        contents = json.loads(path.read_text())
        result[path.parent.name] = {
            "version": contents["version"],
            "format": contents["format"],
            "parts": len(contents["files"]),
            "samples_bytes": sum(item.stat().st_size for item in path.parent.glob("*.samples")),
            "series_bytes": sum(item.stat().st_size for item in path.parent.glob("*.series")),
        }
    return result

def get(path, *, payload=None, timeout=45):
    req = urllib.request.Request("http://127.0.0.1:14820" + path, data=payload)
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return response.read()

def sql(command, timeout=45):
    payload = urllib.parse.urlencode({"sql": command}).encode()
    result = json.loads(get("/v1/sql?db=public", payload=payload, timeout=timeout))
    if result.get("code", 0) or "output" not in result:
        raise RuntimeError(result)
    return result

before = manifest_snapshot()
assert before, "expected Narthex SSTs"
(work / "before.json").write_text(json.dumps(before, indent=2) + "\n")
scope = "o11ybench-dense-sum-compaction-copy.scope"
with (work / "process.log").open("wb") as log:
    process = subprocess.Popen(
        ["systemd-run", "--user", "--scope", "--unit", scope, "-p", "MemoryMax=6G",
         "-p", "MemorySwapMax=0", "--", str(root / "greptime-dense-sum-server"),
         "standalone", "start", "--config-file", str(config_path)],
        cwd=work, stdout=log, stderr=subprocess.STDOUT,
    )
    try:
        deadline = time.monotonic() + 60
        while True:
            try:
                get("/health", timeout=2)
                break
            except (OSError, urllib.error.URLError):
                if process.poll() is not None or time.monotonic() >= deadline:
                    raise
                time.sleep(0.2)
        sql("SHOW CREATE TABLE greptime_physical_table")
        started = time.monotonic()
        statement = "ADMIN COMPACT_TABLE('greptime_physical_table', 'strict_window', '86400')"
        response = sql(statement, timeout=1800)
        result = {"statement": statement, "elapsed_seconds": time.monotonic() - started, "response": response}
        (work / "compaction.json").write_text(json.dumps(result, indent=2) + "\n")
        (work / "metrics.prom").write_bytes(get("/metrics"))
        print(json.dumps(result), flush=True)
    finally:
        subprocess.run(["systemctl", "--user", "stop", scope], capture_output=True, check=False)
        process.wait(timeout=30)
after = manifest_snapshot()
(work / "after.json").write_text(json.dumps(after, indent=2) + "\n")
print(f"Narthex SST directories before {len(before)}, after {len(after)}; new {len(set(after) - set(before))}", flush=True)
assert set(after) - set(before), "compaction produced no new Narthex SST"
