"""Pair flamegraph shares with CPU measurements taken under matching timer settings."""
import json
from pathlib import Path
import re
from runpy import run_path

root = Path(__file__).resolve().parent
profile = run_path(str(root / "summarize-key-join-framing.py"))["profile"]
base = root / "merge-disjoint-indexed-discovery-dedup-shuffle-rate"
roles = ("control", "combined-original", "combined")
groups = {
    "Samples/index": {
        "Zstd decode", "Dense sample codec", "Sample page cache", "Other Narthex scan",
        "IPC decode", "Series index reads", "Sparse key conversion", "Sample conversion",
        "Raw series adaptation",
    },
    "Merge/dedup": {
        "Mito merge", "Mito dedup", "Direct raw cursor merge and dedup",
        "Direct raw chunk assembly", "Merge primitive gather", "Merge key dictionary gather",
        "Merge output batch assembly", "Dedup adjacent key and timestamp check", "Dedup delete filtering",
    },
    "Range evaluation": {"PromQL range evaluation"},
    "Framing/routing": {"Series framing and repartition"},
}
timer_symbols = re.compile(
    r"ColumnarReadMetrics.*(timer|add_elapsed)|BTreeMap<&str, core::time::Duration>|"
    r"Entry<&str, core::time::Duration>"
)


def arm(role, with_timers):
    return base.with_name(base.name + "-" + role + ("-profile" if with_timers else ""))


def rollup(query, role, with_timers):
    directory = arm(role, with_timers)
    flags = json.loads((directory / "toggles.json").read_text())
    assert ("scan_substages" in flags) == with_timers, (role, flags)
    capture = json.loads((directory / f"q{query:02d}-cpu-984.json").read_text())
    assert len(capture["responses"]) == 20 and all("error" not in r for r in capture["responses"])
    cpu = capture["cpu_usec"]["usage_usec"] / 20_000
    counts = profile(directory / f"q{query:02d}.svg")
    total = sum(counts.values())
    observations = [
        sum(n for (tag, _), n in counts.items() if tag in tags) * cpu / total
        for tags in groups.values()
    ]
    bookkeeping = sum(n for (tag, symbol), n in counts.items() if tag in groups["Samples/index"]
                      and timer_symbols.search(symbol)) * cpu / total
    return cpu, *observations, bookkeeping


print("| Query | Narthex arm | Scan subtimers | Total CPU | " + " | ".join(groups) + " | Named timer bookkeeping |")
print("|---|---|---|" + "---:|" * (2 + len(groups)))
for query in (3, 11):
    for role in roles:
        for with_timers in (False, True):
            row = " | ".join(f"{n:.2f}" for n in rollup(query, role, with_timers))
            print(f"| Q{query:02} | {role} | {'on' if with_timers else 'off'} | {row} |")
print("\nCPU values are ms per request. Stage estimates multiply exclusive sample shares by measured")
print("cgroup CPU under the same timer settings. Named bookkeeping is a subset of Samples/index.")
