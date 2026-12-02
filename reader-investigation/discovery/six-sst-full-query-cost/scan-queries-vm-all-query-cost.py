from concurrent.futures import ThreadPoolExecutor
import argparse, concurrent.futures, contextlib, copy, hashlib, json, os, re, socket, statistics, subprocess, sys, time
from datetime import datetime, timezone
import urllib.parse
import urllib.request
from pathlib import Path

out = Path(__file__).resolve().parent
source = out.parents[1] / "o11ybench-v6-fixed-prefix"
suite = Path.home() / "work/o11ybench"
sys.path.insert(0, str(suite / "scripts"))
import run_benchmark_plan as runner
import tomlkit

parser = argparse.ArgumentParser()
parser.add_argument("arms", nargs="+", choices=('merge-disjoint-indexed-discovery-dedup-fast-path-reader-cost-control', 'merge-disjoint-indexed-discovery-dedup-fast-path-reader-cost-control-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-reader-cost-candidate', 'merge-disjoint-indexed-discovery-dedup-fast-path-reader-cost-candidate-reverse')+('merge-disjoint-indexed-discovery-dedup-fast-path-sum-candidate-profile',)+('merge-disjoint-indexed-discovery-dedup-fast-path-sum-control', 'merge-disjoint-indexed-discovery-dedup-fast-path-sum-control-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-sum-candidate', 'merge-disjoint-indexed-discovery-dedup-fast-path-sum-candidate-reverse')+('merge-disjoint-indexed-discovery-dedup-fast-path-steady-control-repeat', 'merge-disjoint-indexed-discovery-dedup-fast-path-steady-control-repeat-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-steady-candidate-repeat', 'merge-disjoint-indexed-discovery-dedup-fast-path-steady-candidate-repeat-reverse')+('merge-disjoint-indexed-discovery-dedup-fast-path-steady-control', 'merge-disjoint-indexed-discovery-dedup-fast-path-steady-control-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-steady-candidate', 'merge-disjoint-indexed-discovery-dedup-fast-path-steady-candidate-reverse')+('merge-disjoint-indexed-discovery-dedup-fast-path-label-control', 'merge-disjoint-indexed-discovery-dedup-fast-path-label-control-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-label-control-profile', 'merge-disjoint-indexed-discovery-dedup-fast-path-label-candidate', 'merge-disjoint-indexed-discovery-dedup-fast-path-label-candidate-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-label-candidate-profile')+('merge-disjoint-indexed-discovery-dedup-fast-path-range-control-full', 'merge-disjoint-indexed-discovery-dedup-fast-path-range-control-full-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-range-dual-full', 'merge-disjoint-indexed-discovery-dedup-fast-path-range-dual-full-reverse')+('merge-disjoint-indexed-discovery-dedup-fast-path-range-control', 'merge-disjoint-indexed-discovery-dedup-fast-path-range-control-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-range-control-profile', 'merge-disjoint-indexed-discovery-dedup-fast-path-range-dual', 'merge-disjoint-indexed-discovery-dedup-fast-path-range-dual-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-range-dual-profile')+('merge-disjoint-indexed-discovery-dedup-fast-path-baseline', 'merge-disjoint-indexed-discovery-dedup-fast-path-baseline-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-baseline-profile', 'merge-disjoint-indexed-discovery-dedup-fast-path-varint', 'merge-disjoint-indexed-discovery-dedup-fast-path-varint-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-varint-profile', 'merge-disjoint-indexed-discovery-dedup-fast-path-typed', 'merge-disjoint-indexed-discovery-dedup-fast-path-typed-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-typed-profile', 'merge-disjoint-indexed-discovery-dedup-fast-path-typed-scalar', 'merge-disjoint-indexed-discovery-dedup-fast-path-typed-scalar-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-typed-scalar-profile', 'merge-disjoint-indexed-discovery-dedup-fast-path-rewritten', 'merge-disjoint-indexed-discovery-dedup-fast-path-rewritten-reverse', 'merge-disjoint-indexed-discovery-dedup-fast-path-rewritten-profile')+('merge-disjoint-indexed-discovery-dedup-shuffle-rate-combined-original', 'merge-disjoint-indexed-discovery-dedup-shuffle-rate-combined-original-reverse', 'merge-disjoint-indexed-discovery-dedup-shuffle-rate-combined-original-profile')+("vm","parquet-on","parquet-off","v6","ipc-candidate","ipc-coalesced","blocks","blocks-indexed","blocks-control","blocks-indexed-control","sparse-raw","sparse-zstd","sparse-blocks","scan-control","scan-bridge","scan-series-control","scan-series-batches","mixed-control","mixed-heads","join-control","join-pushdown","join-vm-order","join-static","blocks-index-coverage","literal-control","literal-eq","mixed-series-columns","mixed-index-coverage","scan-control-reverse","scan-bridge-reverse","mixed-dense","series-new","series-new-columns","series-new-blocks","discovery-new","discovery-indexed","series-new-mask-control","series-new-mask-off","ipc-byte-control","ipc-byte-cache","ipc-byte-dense-borrow","series-new-indexed","ipc-byte-merge-runs","ipc-byte-indexed-final","ipc-byte-indexed-small-control","ipc-byte-indexed-small-cache","merge-disjoint-control","merge-disjoint-batch","merge-disjoint-indexed-final","merge-disjoint-indexed-runs","merge-disjoint-indexed-cache-off","merge-disjoint-indexed-cache-on","merge-disjoint-indexed-p2","merge-disjoint-indexed-p4","merge-disjoint-indexed-p8","merge-disjoint-indexed-followup","merge-disjoint-indexed-storage-control","merge-disjoint-indexed-storage-fast","merge-disjoint-indexed-storage-profile","merge-disjoint-indexed-storage-decoded-cache","merge-disjoint-indexed-storage-decoded-profile","merge-disjoint-indexed-reader-control","merge-disjoint-indexed-reader-fast","merge-disjoint-indexed-reader-cache","merge-disjoint-indexed-reader-profile","merge-disjoint-indexed-adapt-fast","merge-disjoint-indexed-adapt-cache","merge-disjoint-indexed-adapt-profile", 'merge-disjoint-indexed-adapt-isolated-control', 'merge-disjoint-indexed-adapt-isolated-adapter', 'merge-disjoint-indexed-adapt-isolated-control-profile', 'merge-disjoint-indexed-adapt-isolated-adapter-profile', 'merge-disjoint-indexed-value-codecs-control', 'merge-disjoint-indexed-value-codecs-candidate', 'merge-disjoint-indexed-value-codecs-control-profile', 'merge-disjoint-indexed-value-codecs-candidate-profile', 'merge-disjoint-indexed-value-codecs-candidate-reverse', 'merge-disjoint-indexed-value-codecs-control-reverse', 'merge-disjoint-indexed-value-codecs-control-window', 'merge-disjoint-indexed-value-codecs-candidate-window', 'merge-disjoint-indexed-value-codecs-candidate-window-reverse', 'merge-disjoint-indexed-value-codecs-control-window-reverse', 'merge-disjoint-indexed-value-codecs-full-control', 'merge-disjoint-indexed-value-codecs-full-candidate', 'merge-disjoint-indexed-value-codecs-full-control-reverse', 'merge-disjoint-indexed-value-codecs-full-candidate-reverse', 'merge-disjoint-indexed-value-codecs-full-control-profile', 'merge-disjoint-indexed-value-codecs-full-candidate-profile', 'merge-disjoint-indexed-value-codecs-prefix-control', 'merge-disjoint-indexed-value-codecs-prefix-direct-raw-control', 'merge-disjoint-indexed-value-codecs-prefix-raw-routed-control', 'merge-disjoint-indexed-discovery-dedup-reference', 'merge-disjoint-indexed-discovery-dedup-shuffle-rate-control', 'merge-disjoint-indexed-discovery-dedup-shuffle-rate-combined', 'merge-disjoint-indexed-discovery-dedup-shuffle-rate-control-reverse', 'merge-disjoint-indexed-discovery-dedup-shuffle-rate-combined-reverse', 'merge-disjoint-indexed-discovery-dedup-shuffle-rate-control-profile', 'merge-disjoint-indexed-discovery-dedup-shuffle-rate-combined-profile', 'merge-disjoint-indexed-discovery-dedup-next-control', 'merge-disjoint-indexed-discovery-dedup-next-combined', 'merge-disjoint-indexed-discovery-dedup-next-cache-only', 'merge-disjoint-indexed-discovery-dedup-next-head-only', 'merge-disjoint-indexed-discovery-dedup-next-columns-check', 'merge-disjoint-indexed-discovery-dedup-next-control-reverse', 'merge-disjoint-indexed-discovery-dedup-next-combined-reverse', 'merge-disjoint-indexed-discovery-dedup-next-control-profile', 'merge-disjoint-indexed-discovery-dedup-next-combined-profile', 'merge-disjoint-indexed-discovery-dedup-index-cache-control', 'merge-disjoint-indexed-discovery-dedup-index-cache-control-reverse', 'merge-disjoint-indexed-discovery-dedup-index-cache-columns', 'merge-disjoint-indexed-discovery-dedup-index-cache-columns-reverse', 'merge-disjoint-indexed-discovery-dedup-index-cache-blocks', 'merge-disjoint-indexed-discovery-dedup-index-cache-blocks-reverse', 'merge-disjoint-indexed-discovery-dedup-reference-ipc-control', 'merge-disjoint-indexed-discovery-dedup-reference-ipc-cache', 'merge-disjoint-indexed-discovery-dedup-reference-ipc-control-reverse', 'merge-disjoint-indexed-discovery-dedup-reference-ipc-cache-reverse', 'merge-disjoint-indexed-discovery-dedup-reference-reverse', 'merge-disjoint-indexed-discovery-dedup-reference-profile', 'merge-disjoint-indexed-discovery-dedup-bulk', 'merge-disjoint-indexed-discovery-dedup-bulk-reverse', 'merge-disjoint-indexed-discovery-dedup-bulk-profile', 'merge-disjoint-indexed-discovery-dedup-combined', 'merge-disjoint-indexed-discovery-dedup-combined-reverse', 'merge-disjoint-indexed-discovery-dedup-combined-profile', 'merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate', 'merge-disjoint-indexed-value-codecs-prefix-raw-routed-output-only', 'merge-disjoint-indexed-value-codecs-prefix-raw-routed-control-reverse', 'merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate-reverse', 'merge-disjoint-indexed-value-codecs-prefix-raw-routed-control-profile', 'merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate-profile', 'merge-disjoint-indexed-value-codecs-prefix-raw-routed-output-only-profile', 'merge-disjoint-indexed-value-codecs-prefix-direct-raw-candidate', 'merge-disjoint-indexed-value-codecs-prefix-direct-raw-control-reverse', 'merge-disjoint-indexed-value-codecs-prefix-direct-raw-candidate-reverse', 'merge-disjoint-indexed-value-codecs-prefix-direct-raw-control-profile', 'merge-disjoint-indexed-value-codecs-prefix-direct-raw-candidate-profile', 'merge-disjoint-indexed-value-codecs-prefix-candidate', 'merge-disjoint-indexed-value-codecs-prefix-control-reverse', 'merge-disjoint-indexed-value-codecs-prefix-candidate-reverse', 'merge-disjoint-indexed-value-codecs-prefix-control-profile', 'merge-disjoint-indexed-value-codecs-prefix-candidate-profile',"series-new-constant-sequence"))
mode = parser.add_mutually_exclusive_group()
mode.add_argument("--cpu", type=int, metavar="TRIAL")
mode.add_argument("--concurrent-check", type=int, metavar="REQUESTS")
mode.add_argument("--mixed", type=int, metavar="TRIAL")
mode.add_argument("--profile", nargs="+", type=int, metavar="QUERY")
mode.add_argument("--metric-catalog", action="store_true")
mode.add_argument("--coverage", action="store_true")
mode.add_argument("--cold-stages", type=int, metavar="TRIAL")
mode.add_argument("--explain", nargs="+", type=int, metavar="QUERY")
parser.add_argument("--only", nargs="+", type=int)
parser.add_argument("--page-size", type=int)
parser.add_argument("--stage-warmups", type=int, default=0)
parser.add_argument("--window-ms", nargs=2, type=int, metavar=("START", "END"))
args = parser.parse_args()
if (args.profile or args.explain or args.cold_stages) and "vm" in args.arms:
    parser.error("profiling and TQL plans require GreptimeDB")
if args.mixed is not None and (not args.only or len(set(args.only)) < 2 or "vm" in args.arms):
    parser.error("--mixed requires at least two GreptimeDB queries selected with --only")
plan = json.loads((source / "plan.json").read_text())
queries = [line.strip() for line in (suite / plan["query"]["query_file"]).read_text().splitlines()
           if line.strip() and not line.lstrip().startswith("#")]
times = {k: plan["query"][k] for k in ("start","end","step")}
if args.window_ms:
    if args.window_ms[0] >= args.window_ms[1]:
        parser.error("query start must precede end")
    for key, value in zip(("start", "end"), args.window_ms):
        times[key] = datetime.fromtimestamp(value / 1000, timezone.utc).isoformat()

docker = ["sudo","-n","docker"]
vm_name="o11ybench-v6-comparison-vm"

def require_available_ports(ports):
    with contextlib.ExitStack() as stack:
        for port in ports:
            listener = stack.enter_context(socket.socket())
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", port))


def ready(url, native=None):
    for _ in range(90):
        if native is not None:
            native.ensure_running()
        try:
            urllib.request.urlopen(url, timeout=3).close()
        except OSError:
            time.sleep(1)
            continue
        if native is not None:
            native.ensure_running()
        return
    raise RuntimeError(f"no health response: {url}")

def scope_status(scope):
    group = subprocess.check_output(
        ["systemctl", "--user", "show", "--property=ControlGroup", "--value", scope],
        text=True,
    ).strip()
    assert group.startswith("/") and group != "/", group
    root = Path("/sys/fs/cgroup") / group.lstrip("/")
    cpu = dict(line.split() for line in (root / "cpu.stat").read_text().splitlines())
    memory = dict(line.split() for line in (root / "memory.stat").read_text().splitlines())
    return {
        "cpu_usec": int(cpu["usage_usec"]),
        "anonymous_bytes": int(memory["anon"]),
        "peak_bytes": int((root / "memory.peak").read_text()),
    }


def capture_profile(urls, query, work, index, pushdown):
    metrics = urls["metrics"]
    profile = urls["health"].removesuffix("/health") + "/debug/prof/cpu"
    with urllib.request.urlopen(metrics, timeout=30) as response:
        (work / f"q{index:02d}-before.prom").write_bytes(response.read())

    def sample():
        request = urllib.request.Request(
            profile + "?seconds=15&frequency=99&output=flamegraph", data=b""
        )
        with urllib.request.urlopen(request, timeout=40) as response:
            return response.read()

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(sample)
        time.sleep(0.4)
        while not future.done():
            result = read(urls["query_range"], query, pushdown=pushdown)
            if "error" in result:
                raise RuntimeError(result["error"])
        svg = future.result()
    if b"<svg" not in svg:
        raise RuntimeError(svg[:256])
    (work / f"q{index:02d}.svg").write_bytes(svg)
    with urllib.request.urlopen(metrics, timeout=30) as response:
        (work / f"q{index:02d}-after.prom").write_bytes(response.read())


def capture_plan(url, query, work, index):
    start, end = (int(datetime.fromisoformat(times[key]).timestamp()) for key in ("start", "end"))
    for command in ("EXPLAIN", "ANALYZE"):
        sql = f"TQL {command} VERBOSE ({start}, {end}, '{times['step']}') {query}"
        request = urllib.request.Request(url, urllib.parse.urlencode({"sql": sql}).encode())
        with urllib.request.urlopen(request, timeout=60) as response:
            result = json.load(response)
        path = work / f"q{index:02}-{command.lower()}.json"
        path.write_text(json.dumps(result, indent=2))
        assert result.get("code", 0) == 0 and "output" in result, path


def fetch_rows(url, query):
    request = urllib.request.Request(url, urllib.parse.urlencode({"query": query, **times}).encode())
    with urllib.request.urlopen(request, timeout=30) as response:
        data = json.load(response)
    assert data["status"] == "success", data
    return data["data"]["result"]


Q09_LEFT = '8 * rate(container_network_receive_bytes_total{cluster="eks-us-east-1-qa1",namespace=~"app-0"}[5m])'
Q09_RIGHT = 'topk by (cluster, namespace, pod) (1, max by (cluster, namespace, pod) (kube_pod_info{host_network="false"}))'


def read(url, query, *, coverage=False, pushdown=""):
    started=time.monotonic()
    try:
        extra = {}
        if pushdown == "literal-eq":
            query = re.sub(r'=~"([a-zA-Z0-9_-]*)"', r'="\1"', query)
        elif pushdown == "join-static":
            needle = 'kube_pod_info{host_network="false"}'
            assert query.count(needle) == 1
            query = query.replace(needle, needle[:-1] + ',cluster="eks-us-east-1-qa1",namespace=~"app-0"}')
        elif pushdown == "join-vm-order":
            assert Q09_LEFT in query
            rows_left = fetch_rows(url, Q09_LEFT)
            extra["left_ms"] = (time.monotonic() - started) * 1000
            extra["left_series"] = len(rows_left)
            matchers = []
            for label in ("cluster", "namespace", "pod"):
                values = sorted({row["metric"].get(label, "") for row in rows_left})
                if 0 < len(values) <= 100 and "" not in values:
                    pattern = json.dumps("|".join(re.escape(value) for value in values))
                    matchers.append(f"{label}=~{pattern}")
            if matchers:
                needle = 'kube_pod_info{host_network="false"}'
                assert query.count(needle) == 1
                query = query.replace(needle, needle[:-1] + "," + ",".join(matchers) + "}")
        elif pushdown == "join-pushdown":
            assert Q09_RIGHT in query
            rows_right = fetch_rows(url, Q09_RIGHT)
            extra["right_ms"] = (time.monotonic() - started) * 1000
            pods = sorted({row["metric"].get("pod", "") for row in rows_right})
            extra["pod_count"] = len(pods)
            if 0 < len(pods) <= 100 and "" not in pods:
                needle = 'namespace=~"app-0"}'
                assert query.count(needle) == 1
                pattern = json.dumps("|".join(re.escape(pod) for pod in pods))
                query = query.replace(needle, 'namespace=~"app-0",pod=~' + pattern + '}')
        rows = fetch_rows(url, query)
        result = {"ms":(time.monotonic()-started)*1000, "series":len(rows),
                  "points":sum(len(row.get("values",[])) for row in rows), **extra}
        if coverage:
            result["keys"] = sorted(
                (sorted(row["metric"].items()), [ts for ts, _ in row.get("values", [])])
                for row in rows
            )
            ordered = sorted(
                (sorted(row["metric"].items()), row.get("values", [])) for row in rows
            )
            result["value_digest"] = hashlib.sha256(
                json.dumps(ordered, separators=(",", ":")).encode()
            ).hexdigest()
            if pushdown.startswith("mixed-"):
                result["values"] = ordered
        return result
    except Exception as err:
        return {"ms":(time.monotonic()-started)*1000,"error":str(err)}

for arm in args.arms:
    work = out / ("vm-all-query-cost" if arm == "vm" else arm)
    work.mkdir(exist_ok=True)
    result=work/"queries.jsonl"
    prior={json.loads(l)["query"] for l in result.read_text().splitlines()} if result.exists() else set()
    is_vm=arm=="vm"
    base_arm="parquet" if arm.startswith("parquet") else "v6"
    if is_vm:
        urls={"health":"http://127.0.0.1:18428/health","query_range":"http://127.0.0.1:18428/api/v1/query_range"}
    else:
        db = work/"db-data"
        if not db.exists():
            origin=out/"blocks-db"/"db-data" if arm.startswith("blocks") else source/base_arm/"db-data"
            subprocess.run(["cp","-a","--reflink=auto",str(origin),str(work)],check=True)
        target=copy.deepcopy(next(t for t in plan["targets"] if t["name"]==base_arm))
        if arm in ("ipc-candidate","ipc-coalesced","blocks","blocks-indexed","blocks-index-coverage"):
            binary=out/"greptime"
            target["binary"]={"path":str(binary),"sha256":hashlib.file_digest(binary.open("rb"),"sha256").hexdigest()}
        if arm in ("scan-series-control", "scan-series-batches"):
            binary = out / "greptime"
            target["binary"] = {"path": str(binary), "sha256": hashlib.file_digest(binary.open("rb"), "sha256").hexdigest()}
            target["process"]["env"]["MITO_BENCH_IPC_FILTERED_COALESCE"] = "1"
            if arm == "scan-series-batches":
                target["process"]["env"]["MITO_BENCH_SERIES_BATCHES"] = "1"
        if arm in ("scan-control", "scan-bridge", "scan-control-reverse", "scan-bridge-reverse"):
            binary = out / "greptime-scan"
            target["binary"] = {"path": str(binary), "sha256": hashlib.file_digest(binary.open("rb"), "sha256").hexdigest()}
            target["process"]["env"]["MITO_BENCH_IPC_FILTERED_COALESCE"] = "1"
            if arm.startswith("scan-bridge"):
                target["process"]["env"]["MITO_BENCH_IPC_BRIDGE_GAPS"] = "1"
        if arm.startswith(("join-", "literal-")):
            binary = out / "greptime"
            target["binary"] = {"path": str(binary), "sha256": hashlib.file_digest(binary.open("rb"), "sha256").hexdigest()}
            target["process"]["env"] = {}
        if arm.startswith("ipc-byte-"):
            binary = out / "greptime-ipc-cache"
            target["binary"] = {"path": str(binary), "sha256": hashlib.file_digest(binary.open("rb"), "sha256").hexdigest()}
            target["process"]["env"] = {"MITO_BENCH_IPC_FILTERED_COALESCE": "1"}
            if arm == "ipc-byte-cache":
                target["process"]["env"]["MITO_BENCH_IPC_PAGE_CACHE"] = "1"
            if arm == "ipc-byte-dense-borrow":
                target["process"]["env"]["MITO_BENCH_DENSE_BORROW_PAGES"] = "1"
            if arm == "ipc-byte-merge-runs":
                target["process"]["env"]["MITO_BENCH_FLAT_MERGE_RUNS"] = "1"
            if arm.startswith("ipc-byte-indexed-"):
                toggles = json.loads((work / "toggles.json").read_text())
                benchmark_flags = {
                    "ipc_page_cache": "MITO_BENCH_IPC_PAGE_CACHE",
                    "dense_borrow_pages": "MITO_BENCH_DENSE_BORROW_PAGES",
                    "flat_merge_runs": "MITO_BENCH_FLAT_MERGE_RUNS",
                }
                assert set(toggles) <= benchmark_flags.keys()
                target["process"]["env"].update({benchmark_flags[toggle]: "1" for toggle in toggles})
        if arm.startswith("merge-disjoint-"):
            if arm == "merge-disjoint-indexed-followup":
                binary = out / "greptime-scan-followup"
            elif arm.startswith("merge-disjoint-indexed-storage-"):
                binary = out / "greptime-scan-storage"
            elif arm.startswith("merge-disjoint-indexed-reader-"):
                binary = out / "greptime-scan-reader"
            elif arm.startswith("merge-disjoint-indexed-adapt-"):
                binary = out / "greptime-scan-adapt"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-fast-path-reader-cost-candidate"):
                binary = out / "greptime-dense-reader-next-server"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-fast-path-reader-cost-control"):
                binary = out / "greptime-dense-sum-server"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-fast-path-sum-candidate"):
                binary = out / "greptime-dense-sum-server"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-fast-path-sum-control"):
                binary = out / "greptime-steady-rate-server"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-fast-path-steady-candidate"):
                binary = out / "greptime-steady-rate-server"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-fast-path-steady-control"):
                binary = out / "greptime-range-dual-server"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-fast-path-label-candidate"):
                binary = out / "greptime-lazy-label-server"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-fast-path-label-control"):
                binary = out / "greptime-range-dual-server"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-fast-path-range-dual"):
                binary = out / "greptime-range-dual-server"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-fast-path-"):
                binary = out / (
                    "greptime-shuffle-rate-server" if "-fast-path-baseline" in arm
                    else "greptime-scan-fast-path-server"
                )
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-shuffle-rate-"):
                binary = out / ("greptime-shuffle-rate-server" if arm.startswith("merge-disjoint-indexed-discovery-dedup-shuffle-rate-combined") else "greptime-key-join-server")
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-next-"):
                binary = out / "greptime-index-cache-next"
            elif arm.startswith("merge-disjoint-indexed-discovery-dedup-"):
                binary = out / ("greptime-flat-raw-routed" if arm.startswith("merge-disjoint-indexed-discovery-dedup-reference") else "greptime-discovery-dedup-bulk")
            elif arm.startswith("merge-disjoint-indexed-value-codecs-prefix-raw-routed-"):
                binary = out / "greptime-flat-raw-routed"
            elif arm.startswith("merge-disjoint-indexed-value-codecs-prefix-direct-raw-"):
                binary = out / "greptime-flat-raw-output"
            elif arm.startswith("merge-disjoint-indexed-value-codecs-prefix-"):
                binary = out / "greptime-prepared-prefix-merge"
            elif arm.startswith("merge-disjoint-indexed-value-codecs-"):
                binary = out / "greptime-dense-value-codecs"
            elif arm.startswith("merge-disjoint-indexed-"):
                binary = out / "greptime-scan-final"
            else:
                binary = out / "greptime-merge-disjoint"
            target["binary"] = {"path": str(binary), "sha256": hashlib.file_digest(binary.open("rb"), "sha256").hexdigest()}
            target["process"]["env"] = {"MITO_BENCH_IPC_FILTERED_COALESCE": "1"}
            if arm == "merge-disjoint-batch":
                target["process"]["env"]["MITO_BENCH_FLAT_MERGE_DISJOINT_BATCHES"] = "1"
            if arm.startswith("merge-disjoint-indexed-"):
                toggles = json.loads((work / "toggles.json").read_text())
                benchmark_flags = {
                    "ipc_page_cache": "MITO_BENCH_IPC_PAGE_CACHE",
                    "dense_borrow_pages": "MITO_BENCH_DENSE_BORROW_PAGES",
                    "flat_merge_runs": "MITO_BENCH_FLAT_MERGE_RUNS",
                    "flat_merge_disjoint_batches": "MITO_BENCH_FLAT_MERGE_DISJOINT_BATCHES",
                    "typed_merge": "MITO_BENCH_FLAT_MERGE_TYPED_GATHER",
                    "key_runs": "MITO_BENCH_FLAT_MERGE_KEY_RUNS",
                    "direct_dedup": "MITO_BENCH_FLAT_DIRECT_DEDUP",
                    "frame_fallback": "GREPTIME_BENCH_FALLBACK_SERIES_FRAMES",
                    "scalar_put": "MITO_BENCH_SCALAR_PUT_MERGE",
                    "scan_substages": "MITO_BENCH_SCAN_SUBSTAGES",
                    "decoded_float_cache": "MITO_BENCH_DECODED_FLOAT_CACHE",
                    "borrow_prefetched": "MITO_BENCH_BORROW_PREFETCHED_COLUMNS",
                    "prefetch_boundary": "MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS",
                    "ipc_sparse_groups": "MITO_BENCH_IPC_SPARSE_GROUPS",
                    "indexed_adaptation": "MITO_BENCH_INDEXED_SAMPLE_ADAPTATION",
                    "prepared_prefix_merge": "MITO_BENCH_PREPARED_PREFIX_MERGE",
                    "flat_raw_output": "MITO_BENCH_FLAT_RAW_OUTPUT",
                    "flat_raw_input": "MITO_BENCH_FLAT_RAW_INPUT",
                    "canonical_sample_keys": "MITO_BENCH_CANONICAL_SAMPLE_KEYS",
                    "dedup_discovery_batches": "MITO_BENCH_DEDUP_DISCOVERY_BATCHES",
                    "decoded_index_columns": "MITO_BENCH_DECODED_SERIES_COLUMNS",
                    "decoded_index_blocks": "MITO_BENCH_DECODED_SERIES_BLOCKS",
                    "prefetch_series_index_head": "MITO_BENCH_PREFETCH_SERIES_INDEX_HEAD",
                }
                assert set(toggles) <= benchmark_flags.keys()
                target["process"]["env"].update({benchmark_flags[toggle]: "1" for toggle in toggles})
        if arm.startswith("discovery-"):
            binary = out / "greptime-discovery"
            target["binary"] = {"path": str(binary), "sha256": hashlib.file_digest(binary.open("rb"), "sha256").hexdigest()}
            target["process"]["env"] = {"MITO_BENCH_IPC_FILTERED_COALESCE": "1"}
        if arm.startswith("series-new"):
            binary = out / "greptime-series"
            target["binary"] = {"path": str(binary), "sha256": hashlib.file_digest(binary.open("rb"), "sha256").hexdigest()}
            target["process"]["env"] = {"MITO_BENCH_IPC_FILTERED_COALESCE": "1"}
            if arm in ("series-new-columns", "series-new-blocks"):
                target["process"]["env"]["MITO_BENCH_DECODED_SERIES_COLUMNS"] = "1"
            if arm == "series-new-blocks":
                target["process"]["env"]["MITO_BENCH_DECODED_SERIES_BLOCKS"] = "1"
        if arm in ("mixed-control", "mixed-heads", "mixed-series-columns", "mixed-index-coverage", "mixed-dense"):
            binary = out / "greptime-mixed"
            target["binary"] = {"path": str(binary), "sha256": hashlib.file_digest(binary.open("rb"), "sha256").hexdigest()}
            target["process"]["env"] = {"MITO_BENCH_IPC_FILTERED_COALESCE": "1"}
            if arm == "mixed-heads":
                target["process"]["env"]["MITO_BENCH_PARALLEL_SAMPLE_HEADS"] = "1"
            if arm == "mixed-series-columns":
                target["process"]["env"]["MITO_BENCH_DECODED_SERIES_COLUMNS"] = "1"
        if arm=="ipc-coalesced":
            target["process"]["env"]["MITO_BENCH_IPC_FILTERED_COALESCE"]="1"
        if arm.startswith("blocks"):
            target["process"]["env"]={}
        config=tomlkit.parse(Path(target["config"]["path"]).read_text())
        if arm in ("merge-disjoint-indexed-p2", "merge-disjoint-indexed-p4", "merge-disjoint-indexed-p8"):
            config["query"]["parallelism"] = int(arm[-1])
        elif arm == "merge-disjoint-indexed-followup" or arm.startswith(("merge-disjoint-indexed-storage-", "merge-disjoint-indexed-reader-", "merge-disjoint-indexed-adapt-", "merge-disjoint-indexed-value-codecs-", "merge-disjoint-indexed-discovery-dedup-")):
            config["query"]["parallelism"] = 4
        mito=next(x["mito"] for x in config["region_engine"] if "mito" in x)
        if arm in ("blocks-index-coverage", "mixed-index-coverage"):
            mito["experimental_series_index_min_files"] = 1
        if arm == "series-new-mask-off":
            mito["prefilter_result_cache_size"] = "0B"
        mito["selector_result_cache_size"]="0B"
        mito["range_result_cache_size"]="512MB" if arm=="parquet-on" else "0B"
        p=work/"query-controls.toml"
        p.write_text(tomlkit.dumps(config))
        target["config"]={"path":str(p),"sha256":hashlib.sha256(p.read_bytes()).hexdigest()}
        urls=runner.target_urls(target)
        spec=runner.managed_greptimedb.launch_spec(target,work)
        (work/"effective-config.toml").write_text(spec["config"])
        if arm.startswith("merge-disjoint-indexed-"):
            launch_evidence = {
                "binary": target["binary"],
                "benchmark_flags": {
                    key: value for key, value in spec["env"].items() if key.startswith("MITO_BENCH_")
                },
            }
            (work / "benchmark-launch.json").write_text(json.dumps(launch_evidence, indent=2))
        scope = f"o11ybench-layout-{arm}.scope"
        command=["systemd-run","--user","--scope","--unit",scope,
                 "-p","MemoryMax=6G","-p","MemorySwapMax=0","--",*spec["command"]]
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("GREPTIMEDB_", "MITO_BENCH_"))}
        env.update(spec["env"])
        if args.page_size is not None:
            env["GREPTIME_PARQUET_PAGE_SIZE"] = str(args.page_size)
    if arm in ("blocks-indexed", "blocks-indexed-control", "blocks-index-coverage", "mixed-index-coverage") and not (work/"series-index-build.json").exists():
        native=runner.managed_greptimedb.ManagedGreptimeDB(target,work)
        try:
            require_available_ports(spec["ports"])
            native.log=(work/"index-build.log").open("wb")
            native.process=subprocess.Popen(command,cwd=work,env=env,stdout=native.log,
                                            stderr=subprocess.STDOUT,start_new_session=True)
            ready(urls["health"], native)
            start=time.monotonic()
            body=urllib.parse.urlencode({"sql":"ADMIN BUILD_SERIES_INDEX('greptime_physical_table')"}).encode()
            with urllib.request.urlopen(urllib.request.Request(urls["sql"],body),timeout=1800) as response:
                data=json.load(response)
            assert data.get("code",0)==0 and "output" in data, data
            (work/"series-index-build.json").write_text(json.dumps({"response":data,"seconds":time.monotonic()-start},indent=2))
        finally:
            subprocess.run(["systemctl", "--user", "stop", scope], check=False, capture_output=True)
            native.stop()
    for index,query in enumerate(queries,1):
        if args.only and index not in args.only:
            continue
        if arm.startswith("join-") and index != 9:
            continue
        if args.explain:
            if index not in args.explain or (work / f"q{index:02}-analyze.json").exists():
                continue
        elif args.profile:
            if index not in args.profile or (work / f"q{index:02d}.svg").exists():
                continue
        elif args.coverage:
            if index != (9 if arm.startswith("join-") else 1):
                break
        elif args.mixed is not None:
            if index != min(args.only):
                break
        elif not args.metric_catalog and args.cold_stages is None and args.cpu is None and args.concurrent_check is None and index in prior:
            continue
        native=None
        try:
            if is_vm:
                subprocess.run(docker+["start",vm_name],check=True,stdout=subprocess.DEVNULL)
            else:
                require_available_ports(spec["ports"])
                native=runner.managed_greptimedb.ManagedGreptimeDB(target,work)
                suffix = (
                    "-catalog" if args.metric_catalog else "-plan" if args.explain else "-profile" if args.profile
                    else "-coverage" if args.coverage else f"-mixed-{args.mixed}" if args.mixed is not None
                    else f"-concurrent-workers-{env.get('GREPTIME_NARTHEX_CACHE_LOAD_WORKERS', 'default')}"
                    if args.concurrent_check is not None
                    else f"-cold-{args.cold_stages}" if args.cold_stages is not None else ""
                )
                native.log=(work/f"q{index:02d}{suffix}.log").open("wb")
                native.process=subprocess.Popen(command,cwd=work,env=env,stdout=native.log,
                                                stderr=subprocess.STDOUT,start_new_session=True)
            ready(urls["health"], native)
            if args.metric_catalog:
                sql = "SELECT table_name, table_id FROM information_schema.tables WHERE table_schema = 'public'"
                request = urllib.request.Request(urls["sql"], urllib.parse.urlencode({"sql": sql}).encode())
                with urllib.request.urlopen(request, timeout=30) as response:
                    catalog = json.load(response)
                assert catalog.get("code", 0) == 0 and "output" in catalog, catalog
                (out / "value-codecs-metric-catalog.json").write_text(json.dumps(catalog, indent=2))
                break
            if args.mixed is not None:
                rounds = []
                memory = {"ready": scope_status(scope)}
                expected = json.loads((work / "coverage.json").read_text())
                for round_index in range(7):
                    if round_index in (0, 3):
                        label = "first" if round_index == 0 else "warm"
                        memory[label] = scope_status(scope)
                        with urllib.request.urlopen(urls["metrics"], timeout=30) as snapshot:
                            (work / f"mixed-{args.mixed}-{label}.prom").write_bytes(snapshot.read())
                    measurements = []
                    for query_index in args.only:
                        record = read(urls["query_range"], queries[query_index - 1], pushdown=arm)
                        reference = expected[query_index - 1]
                        assert "error" not in record, record
                        assert (record["series"], record["points"]) == (
                            reference["series"], reference["points"]
                        ), (arm, query_index)
                        measurements.append({"query": query_index, **record})
                    rounds.append(measurements)
                memory["after"] = scope_status(scope)
                with urllib.request.urlopen(urls["metrics"], timeout=30) as snapshot:
                    (work / f"mixed-{args.mixed}-after.prom").write_bytes(snapshot.read())
                (work / f"mixed-{args.mixed}.json").write_text(json.dumps(rounds, indent=2))
                (work / f"mixed-{args.mixed}-cgroup.json").write_text(json.dumps(memory, indent=2))
                continue
            if args.concurrent_check is not None:
                expected = json.loads((work / "coverage.json").read_text())[index - 1]

                def verify_request(_):
                    result = read(urls["query_range"], query, coverage=True, pushdown=arm)
                    assert "error" not in result, (arm, index, result)
                    assert result["value_digest"] == expected["value_digest"], (arm, index)
                    assert json.dumps(result["keys"]) == json.dumps(expected["keys"]), (arm, index)
                    return result["ms"]

                with ThreadPoolExecutor(max_workers=args.concurrent_check) as executor:
                    latencies = list(executor.map(verify_request, range(args.concurrent_check)))
                worker_limit = env.get("GREPTIME_NARTHEX_CACHE_LOAD_WORKERS", "default")
                evidence = {"worker_limit": worker_limit, "latencies_ms": latencies,
                            "series_keys": expected["keys"], "value_digest": expected["value_digest"]}
                path = work / f"q{index:02d}-concurrent-workers-{worker_limit}.json"
                path.write_text(json.dumps(evidence))
                print(f"Q{index:02d} {arm} concurrent exact responses ({worker_limit} workers) {latencies}", flush=True)
                continue
            if args.cpu is not None:
                if is_vm:
                    pid = subprocess.check_output(docker + ["inspect", "--format", "{{.State.Pid}}", vm_name], text=True).strip()
                    groups = Path(f"/proc/{pid}/cgroup").read_text().splitlines()
                    group, = (row.removeprefix("0::") for row in groups if row.startswith("0::"))
                else:
                    group = subprocess.check_output(
                        ["systemctl", "--user", "show", "--property=ControlGroup", "--value", scope], text=True
                    ).strip()
                assert group.startswith("/") and group != "/", group
                cgroup = Path("/sys/fs/cgroup") / group.lstrip("/")
                cpu_stat = cgroup / "cpu.stat"

                def memory_snapshot():
                    try:
                        stats = dict(line.split() for line in (cgroup / "memory.stat").read_text().splitlines())
                        return {
                            "anon": int(stats["anon"]),
                            "file": int(stats["file"]),
                            "current": int((cgroup / "memory.current").read_text()),
                            "peak": int((cgroup / "memory.peak").read_text()),
                        }
                    except FileNotFoundError:
                        return None

                memory_ready = memory_snapshot()
                for _ in range(3):
                    result = read(urls["query_range"], query, pushdown=arm)
                    assert "error" not in result, result
                def cpu_snapshot():
                    return {name: int(value) for name, value in
                            (line.split() for line in cpu_stat.read_text().splitlines())}
                memory_warm = memory_snapshot()
                before = cpu_snapshot()
                started = time.monotonic_ns()
                responses = [read(urls["query_range"], query, pushdown=arm) for _ in range(20)]
                elapsed = time.monotonic_ns() - started
                after = cpu_snapshot()
                assert all("error" not in response for response in responses), responses
                delta = {name: after[name] - before[name] for name in ("usage_usec", "user_usec", "system_usec")}
                result = {
                    "wall_ns": elapsed, "cpu_usec": delta, "responses": responses,
                    "memory_bytes": {"ready": memory_ready, "warm": memory_warm, "after": memory_snapshot()},
                }
                (work / f"q{index:02}-cpu-{args.cpu}.json").write_text(json.dumps(result))
                continue
            if args.explain:
                for _ in range(args.stage_warmups):
                    warm = read(urls["query_range"], query, pushdown=arm)
                    assert "error" not in warm, warm
                capture_plan(urls["sql"], query, work, index)
                continue
            if args.profile:
                for _ in range(max(3, args.stage_warmups)):
                    warm = read(urls["query_range"], query, pushdown=arm)
                    assert "error" not in warm, warm
                capture_profile(urls, query, work, index, arm)
                continue
            if args.cold_stages is not None:
                path = work / f"q{index:02d}-cold-{args.cold_stages}"
                for _ in range(args.stage_warmups):
                    warm = read(urls["query_range"], query, pushdown=arm)
                    assert "error" not in warm, warm
                with urllib.request.urlopen(urls["metrics"], timeout=30) as response:
                    path.with_suffix(".before.prom").write_bytes(response.read())
                result = read(urls["query_range"], query, pushdown=arm)
                assert "error" not in result, result
                with urllib.request.urlopen(urls["metrics"], timeout=30) as response:
                    path.with_suffix(".after.prom").write_bytes(response.read())
                path.with_suffix(".json").write_text(json.dumps(result))
                continue
            if args.coverage:
                output = (
                    [read(urls["query_range"], query, coverage=True, pushdown=arm)]
                    if arm.startswith("join-") else
                    [read(urls["query_range"], q, coverage=True, pushdown=arm) for q in queries]
                )
                (work / "coverage.json").write_text(json.dumps(output))
                assert all("error" not in record for record in output), output
                continue
            cold=read(urls["query_range"],query,pushdown=arm)
            warmups=[read(urls["query_range"],query,pushdown=arm) for _ in range(2)]
            hot=[read(urls["query_range"],query,pushdown=arm) for _ in range(10)]
            valid=sorted(x["ms"] for x in hot if "error" not in x)
            output={"arm":arm,"query":index,"cold":cold,"warmups":warmups,"hot":hot,
                    "hot_avg_ms":statistics.mean(valid) if valid else None,
                    "p50_ms":statistics.median(valid) if valid else None,
                    "p95_ms":valid[-1] if valid else None,
                    "filesystem_cache":"not evicted; process-cold"}
            with result.open("a") as handle:
                handle.write(json.dumps(output)+"\n")
            print(arm,index,cold,output["hot_avg_ms"],flush=True)
        finally:
            if native is not None:
                subprocess.run(["systemctl", "--user", "stop", scope], check=False, capture_output=True)
                native.stop()
                require_available_ports(spec["ports"])
            elif is_vm:
                subprocess.run(docker+["stop",vm_name],check=True,stdout=subprocess.DEVNULL)
