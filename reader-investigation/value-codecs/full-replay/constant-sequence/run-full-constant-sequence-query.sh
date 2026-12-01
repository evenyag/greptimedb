#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while [[ ! -f full-sequence-constant.exit ]]; do
    tmux has-session -t narthex-full-sequence-constant || exit 1
    sleep 3
done
test "$(cat full-sequence-constant.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
base=merge-disjoint-indexed-value-codecs-prefix-sequence
python="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
for mode in control constant control-reverse constant-reverse; do
    arm="$base-$mode"
    mkdir -p "$arm"
    fixture=value-codecs-full-fixture
    if [[ "$mode" == constant* ]]; then fixture=value-sequences-constant-fixture; fi
    test -d "$fixture/db-data"
    ln -sfn "../$fixture/db-data" "$arm/db-data"
    cp merge-disjoint-indexed-value-codecs-prefix-control/toggles.json "$arm/toggles.json"
done
"$python" scan-queries-sequence.py "$base-control" "$base-constant" --coverage
python3 verify-current-coverage.py merge-disjoint-indexed-value-codecs-full-candidate "$base-control" "$base-constant"
for mode in control constant; do
    cp "$base-$mode/coverage.json" "$base-$mode-reverse/"
done
"$python" scan-queries-sequence.py "$base-control" "$base-constant"
"$python" scan-queries-sequence.py "$base-constant-reverse" "$base-control-reverse"
python3 compare-final-replays.py "$base-control" "$base-constant" >full-constant-sequence-query-forward.md
python3 compare-final-replays.py "$base-control-reverse" "$base-constant-reverse" >full-constant-sequence-query-reverse.md
