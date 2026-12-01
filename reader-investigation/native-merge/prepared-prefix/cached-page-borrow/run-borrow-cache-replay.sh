#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
test "$(cat prepared-prefix-build.exit)" = 0
base=merge-disjoint-indexed-value-codecs-prefix-borrow-cache
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
for mode in control candidate control-reverse candidate-reverse control-profile candidate-profile; do
    arm="$base-$mode"
    mkdir -p "$arm"
    ln -sfn ../value-codecs-full-fixture/db-data "$arm/db-data"
    flags=$(jq -c . merge-disjoint-indexed-value-codecs-prefix-control/toggles.json)
    if [[ "$mode" == candidate* ]]; then flags=$(jq -c '. + ["dense_borrow_pages"]' <<< "$flags"); fi
    if [[ "$mode" == *-profile ]]; then flags=$(jq -c '. + ["scan_substages"]' <<< "$flags"); fi
    printf '%s\n' "$flags" >"$arm/toggles.json"
done
"$p" scan-queries-borrow-cache.py "$base-control" "$base-candidate" --coverage
python3 verify-current-coverage.py merge-disjoint-indexed-value-codecs-full-candidate "$base-control" "$base-candidate"
"$p" scan-queries-borrow-cache.py "$base-control" "$base-candidate" --only 5 11
"$p" scan-queries-borrow-cache.py "$base-candidate-reverse" "$base-control-reverse" --only 5 11
"$p" scan-queries-borrow-cache.py "$base-control-profile" "$base-candidate-profile" --only 5 11 --cold-stages 797 --stage-warmups 3
for q in 5 11; do
    python3 scan-stages.py "$q" "$base-control-profile" "$base-candidate-profile" --cold-trials 797 >"borrow-cache-stages-q$q.md"
done
