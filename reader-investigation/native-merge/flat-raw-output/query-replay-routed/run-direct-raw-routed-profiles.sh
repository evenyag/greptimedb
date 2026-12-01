#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while [[ ! -f direct-raw-routed-replay.exit ]]; do
    tmux has-session -t narthex-direct-raw-routed-nightly || exit 1
    sleep 4
done
test "$(cat direct-raw-routed-replay.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-value-codecs-prefix-raw-routed
"$p" scan-queries-raw-routed.py "$base-control" "$base-output-only" "$base-candidate" --only 5 11 --cpu 1
"$p" scan-queries-raw-routed.py "$base-control" "$base-output-only" "$base-candidate" --profile 5 11
for q in 05 11; do
    python3 summarize-direct-raw-flamegraphs.py "$base-control/q$q.svg" "$base-output-only/q$q.svg" "$base-candidate/q$q.svg" >"direct-raw-routed-cpu-shares-q$q.md"
done
