#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while [[ ! -f discovery-dedup-bulk-profiles.exit ]]; do
    tmux has-session -t =narthex-discovery-server-profiles || exit 1
    sleep 5
done
test "$(cat discovery-dedup-bulk-profiles.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
stem=merge-disjoint-indexed-discovery-dedup
prior=merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate
"$p" scan-queries-discovery-dedup.py "$stem-combined-profile" --only 6 10 --cold-stages 810 --stage-warmups 3
"$p" scan-queries-discovery-dedup.py "$stem-combined" --only 6 10 --cpu 1
"$p" scan-queries-discovery-dedup.py "$stem-combined" --only 6 10 --profile 6 10
for q in 06 10; do
    python3 summarize-direct-raw-flamegraphs.py "$prior/q$q.svg" "$stem-combined/q$q.svg" >"discovery-dedup-bulk-cpu-shares-q$q.md"
done
