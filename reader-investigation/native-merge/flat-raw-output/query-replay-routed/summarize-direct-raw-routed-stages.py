"""Compare representative profiled requests using matching metric boundaries."""
import json
from pathlib import Path
from typing import Callable

root = Path(__file__).resolve().parent
base = "merge-disjoint-indexed-value-codecs-prefix-raw-routed"
stages = {
    "Series discovery": "columnar_prepare_discovery_wall",
    "Sample metadata": "columnar_metadata_wall",
    "Sample payload fetch": "columnar_payload_fetch_wall",
    "Sample decode": "columnar_decode",
    "Sample adaptation": "columnar_sample_adapt",
    "Flat merge including waits": "flat_merge",
    "Flat merge fetch": "flat_merge_fetch",
    "Flat merge initialization": "flat_merge_init",
    "Flat dedup": "flat_dedup",
    "Raw merge including waits and dedup": "raw_merge_pull",
}
count_label = 'greptime_servers_http_prometheus_promql_elapsed_count{db="public",method="range_query"}'


def metrics(path: Path) -> dict[str, float]:
    result = {}
    for line in path.read_text().splitlines():
        if line.startswith("greptime_"):
            key, value = line.rsplit(" ", 1)
            result[key] = float(value)
    return result


def load(query: int, mode: str) -> tuple[float, Callable[[str], float | None]]:
    path = root / f"{base}-{mode}-profile" / f"q{query:02d}-cold-800"
    before, after = (metrics(path.with_suffix(f".{tag}.prom")) for tag in ("before", "after"))
    assert after[count_label] - before.get(count_label, 0) == 1, path
    row = json.loads(path.with_suffix(".json").read_text())
    assert "error" not in row, row

    def delta(stage: str) -> float | None:
        key = f'greptime_mito_read_stage_elapsed_sum{{stage="{stage}"}}'
        return 1000 * (after[key] - before.get(key, 0)) if key in after else None

    return row["ms"], delta


def fmt(value: float | None) -> str:
    return "—" if value is None else f"{value:.2f}"


arms = {(q, mode): load(q, mode) for q in (5, 11) for mode in ("control", "output-only", "candidate")}
print("| Stage (ms) | Q05 flat | Q05 raw output | Q05 combined | Q11 flat | Q11 raw output | Q11 combined |")
print("|---|" + "---:|" * len(arms))
print("| HTTP latency | " + " | ".join(fmt(ms) for ms, _ in arms.values()) + " |")
for name, stage in stages.items():
    print(f"| {name} | " + " | ".join(fmt(delta(stage)) for _, delta in arms.values()) + " |")
print()
print("Each arm is one warm request after three warmups. Stage metrics accumulate across workers and can overlap.")
