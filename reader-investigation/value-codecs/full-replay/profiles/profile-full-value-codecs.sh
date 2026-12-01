#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
test "$(cat full-value-codecs-replay.exit)" = 0
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-value-codecs-full
"$p" scan-queries.py "$base-control" "$base-candidate" --profile 5 11
"$p" scan-queries.py "$base-control" "$base-candidate" --only 5 11 --cpu 1
for q in 05 11; do
    python3 summarize-scan-flamegraphs.py "$base-control/q$q.svg" "$base-candidate/q$q.svg" >"full-value-codecs-cpu-shares-q$q.md"
done
