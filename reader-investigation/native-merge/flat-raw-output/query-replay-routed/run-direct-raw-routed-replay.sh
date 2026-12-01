#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
read -r sha _ <direct-raw-routed-build.pin
./greptime-flat-raw-routed --version | grep -Fxq "commit: $sha"
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-value-codecs-prefix-raw-routed
for mode in control candidate output-only control-reverse candidate-reverse control-profile candidate-profile output-only-profile; do
    arm="$base-$mode"
    mkdir -p "$arm"
    ln -sfn ../value-sequences-constant-fixture/db-data "$arm/db-data"
    flags=$(jq -c . merge-disjoint-indexed-value-codecs-prefix-control/toggles.json)
    if [[ "$mode" == candidate* || "$mode" == output-only* ]]; then
        flags=$(jq -c '. + ["flat_raw_output"]' <<< "$flags")
    fi
    if [[ "$mode" == candidate* ]]; then
        flags=$(jq -c '. + ["flat_raw_input", "canonical_sample_keys"]' <<< "$flags")
    fi
    if [[ "$mode" == *-profile ]]; then flags=$(jq -c '. + ["scan_substages"]' <<< "$flags"); fi
    printf '%s\n' "$flags" >"$arm/toggles.json"
done
"$p" scan-queries-raw-routed.py "$base-control" "$base-candidate" "$base-output-only" --coverage
python3 verify-current-coverage.py merge-disjoint-indexed-value-codecs-full-candidate "$base-control" "$base-candidate" "$base-output-only"
"$p" scan-queries-raw-routed.py "$base-control-profile" "$base-candidate-profile" "$base-output-only-profile" --only 5 11 --cold-stages 800 --stage-warmups 3
python3 verify-direct-raw-routed.py "$base-control-profile" "$base-candidate-profile" --dense
python3 verify-direct-raw-routed.py "$base-control-profile" "$base-output-only-profile"
for mode in control candidate; do cp "$base-$mode/coverage.json" "$base-$mode-reverse/"; done
"$p" scan-queries-raw-routed.py "$base-control" "$base-candidate"
"$p" scan-queries-raw-routed.py "$base-candidate-reverse" "$base-control-reverse"
"$p" scan-queries-raw-routed.py "$base-output-only" --only 5 11
python3 compare-final-replays.py "$base-control" "$base-candidate" >direct-raw-routed-forward.md
python3 compare-final-replays.py "$base-control-reverse" "$base-candidate-reverse" >direct-raw-routed-reverse.md
