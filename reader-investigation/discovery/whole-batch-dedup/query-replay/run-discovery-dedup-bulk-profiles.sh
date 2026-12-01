#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while [[ ! -f discovery-dedup-bulk-replay.exit ]]; do
    tmux has-session -t =narthex-discovery-dedup-nightly || exit 1
    sleep 5
done
test "$(cat discovery-dedup-bulk-replay.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup
python3 summarize-discovery-dedup-bulk.py >discovery-dedup-bulk-summary.md
"$p" scan-queries-discovery-dedup.py "$base-reference" "$base-bulk" "$base-combined" --only 5 11 --cpu 1
"$p" scan-queries-discovery-dedup.py "$base-reference" "$base-bulk" "$base-combined" --profile 5 11
for q in 05 11; do
    python3 summarize-direct-raw-flamegraphs.py "$base-reference/q$q.svg" "$base-bulk/q$q.svg" "$base-combined/q$q.svg" >"discovery-dedup-bulk-cpu-shares-q$q.md"
done
