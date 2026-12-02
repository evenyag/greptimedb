"""Print request timings and storage counter deltas from paired scrapes."""
import json
from pathlib import Path
import re

root = Path(__file__).resolve().parent / "raw"
stages = {
    "Prepare": "columnar_prepare_wall",
    "Metadata": "columnar_metadata_wall",
    "Payload fetch": "columnar_payload_fetch_wall",
    "Decode": "columnar_decode",
    "Timestamp": "dense_timestamp_numbers",
    "Float": "dense_float_numbers",
    "Adapt": "columnar_sample_adapt",
}
counts = {"Payload reads": "payload_reads", "Cache misses": "payload_cache_misses", "Scalar blocks": "sample_scalar_put_blocks"}


def delta(request, metric, label):
    pattern = re.compile(rf'^{metric}\{{{label}="([^"]+)"\}} (\S+)$', re.M)
    before, after = [
        {key: float(value) for key, value in pattern.findall(request.with_suffix(f".{phase}.prom").read_text())}
        for phase in ("before", "after")
    ]
    return {key: value - before.get(key, 0) for key, value in after.items()}


print("| Query | Subtimers | Request | Wall | " + " | ".join((*stages, *counts)) + " |")
print("|---|---|---|---:|" + "---:|" * (len(stages) + len(counts)))
for query in (10, 11):
    for suffix in ("", "-profile"):
        arm = root / f"merge-disjoint-indexed-discovery-dedup-fast-path-sum-candidate{suffix}"
        for run, request_type in ((840, "First"), (841, "Warm")):
            name = arm / f"q{query:02d}-cold-{run}"
            wall = json.loads(name.with_suffix(".json").read_text())["ms"]
            times = delta(name, "greptime_mito_read_stage_elapsed_sum", "stage")
            totals = delta(name, "greptime_mito_columnar_read_count", "type")
            values = [f"{wall:.2f}"]
            values.extend(f"{times[stage]*1000:.2f}" if stage in times else "—" for stage in stages.values())
            values.extend(f"{totals.get(counter, 0):.0f}" for counter in counts.values())
            print(f"| Q{query:02d} | {'On' if suffix else 'Off'} | {request_type} | " + " | ".join(values) + " |")
