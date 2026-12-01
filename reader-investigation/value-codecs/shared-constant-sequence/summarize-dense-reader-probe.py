"""Compare the real-SST runner's ordered control and candidate repetitions."""
import argparse
from ast import literal_eval
from pathlib import Path
from statistics import median

parser = argparse.ArgumentParser()
parser.add_argument("prefix")
args = parser.parse_args()
print("| Metric table | Rows | Control median (ms) | Candidate median (ms) | Change |")
print("|---|---:|---:|---:|---:|")
for table in (1036, 1126):
    samples = {}
    digests = set()
    for arm in ("control", "candidate"):
        samples[arm] = []
        for retry in (1, 2):
            log = Path(f"{args.prefix}-{table}-{arm}-{retry}.log")
            keys, output, timings = log.read_text().splitlines()
            digests.add((keys, output))
            durations = literal_eval(timings.removeprefix("timings "))
            assert len(durations) == 5, log
            samples[arm].extend(durations)
    assert len(digests) == 1, digests
    ((_, output),) = digests
    rows = int(output.split()[0])
    base, candidate = map(median, samples.values())
    print(f"| {table} | {rows:,} | {base:.2f} | {candidate:.2f} | {candidate / base - 1:+.1%} |")
