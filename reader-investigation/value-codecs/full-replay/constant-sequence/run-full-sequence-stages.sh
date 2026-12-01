#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while [[ ! -f full-constant-sequence-query.exit ]]; do
    tmux has-session -t narthex-full-sequence-query || exit 1
    sleep 3
done
test "$(cat full-constant-sequence-query.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
base=merge-disjoint-indexed-value-codecs-prefix-sequence
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
for mode in control constant; do
    arm="$base-$mode-profile"
    mkdir -p "$arm"
    ln -sfn "$(readlink "$base-$mode/db-data")" "$arm/db-data"
    jq '. + ["scan_substages"]' "$base-$mode/toggles.json" >"$arm/toggles.json"
done
"$p" scan-queries-sequence-profile.py "$base-control-profile" "$base-constant-profile" --only 5 11 --cold-stages 798 --stage-warmups 3
for q in 5 11; do
    python3 scan-stages.py "$q" "$base-control-profile" "$base-constant-profile" --cold-trials 798 >"full-sequence-stages-q$q.md"
done
