"""Collect warm CPU profiles on the same VictoriaMetrics range-query workload."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import statistics
import subprocess
import time
from urllib.request import Request, urlopen
from urllib.parse import urlencode

root = Path(__file__).resolve().parent
plan = json.loads((root.parents[1] / "o11ybench-v6-fixed-prefix" / "plan.json").read_text())
query_config = plan["query"]
fixture = Path.home() / "work/o11ybench" / query_config["query_file"]
queries = [line.strip() for line in fixture.read_text().splitlines()
           if line.strip() and not line.lstrip().startswith("#")]
assert len(queries) == 12
base = "http://127.0.0.1:18428"
docker = ["sudo", "-n", "docker"]
name = "o11ybench-v6-comparison-vm"
dest = root / "vm-all-query-pprof"
dest.mkdir(exist_ok=True)

def request(path, payload=None, timeout=25):
    with urlopen(Request(base+path, payload), timeout=timeout) as response:
        return response.read()

def read(payload):
    start = time.monotonic()
    result = json.loads(request("/api/v1/query_range", payload))
    assert result["status"] == "success"
    return (time.monotonic()-start)*1000, len(result["data"]["result"])

subprocess.run([*docker, "start", name], check=True)
try:
    for _ in range(60):
        try:
            request("/health", timeout=2)
            break
        except OSError:
            time.sleep(1)
    else:
        raise RuntimeError("VictoriaMetrics did not become healthy")

    for query in range(1,13):
        fields = {key: query_config[key] for key in ("start", "end", "step")}
        payload = urlencode({**fields, "query": queries[query-1]}).encode()
        _, series = read(payload)
        assert read(payload)[1] == series
        with ThreadPoolExecutor(1) as pool:
            task = pool.submit(request, "/debug/pprof/profile?seconds=12")
            results = []
            while not task.done():
                elapsed, count = read(payload)
                assert count == series
                results.append(elapsed)
            profile = task.result()
        assert profile.startswith(b"\x1f\x8b") and results
        (dest / f"q{query:02}.pb.gz").write_bytes(profile)
        print(query, len(results), round(statistics.median(results),2), len(profile), flush=True)
finally:
    subprocess.run([*docker,"stop",name], check=True)
