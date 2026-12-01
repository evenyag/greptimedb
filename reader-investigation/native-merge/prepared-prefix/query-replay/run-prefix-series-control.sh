#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while [[ ! -f prepared-prefix-query-replay.exit ]]; do
    tmux has-session -t narthex-prepared-prefix-query 2>/dev/null || exit 1
    sleep 2
done
test "$(cat prepared-prefix-query-replay.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
base=merge-disjoint-indexed-value-codecs-prefix
arm="$base-series-batches"
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
for name in "$arm" "$arm-profile"; do
    mkdir -p "$name"
    ln -sfn ../value-codecs-full-fixture/db-data "$name/db-data"
    jq '. + ["series_batches"]' "$base-control/toggles.json" >"$name/toggles.json"
done
jq '. + ["scan_substages"]' "$arm/toggles.json" >"$arm-profile/toggles.json"
"$p" scan-queries-prefix-series-control.py "$arm" --coverage
python3 verify-current-coverage.py merge-disjoint-indexed-value-codecs-full-candidate "$arm"
"$p" scan-queries-prefix-series-control.py "$arm" --only 5 10 11
"$p" scan-queries-prefix-series-control.py "$arm-profile" --only 5 11 --cold-stages 796 --stage-warmups 3
for q in 5 11; do
    python3 scan-stages.py "$q" "$arm-profile" --cold-trials 796 >"prepared-prefix-series-control-stages-q$q.md"
done
