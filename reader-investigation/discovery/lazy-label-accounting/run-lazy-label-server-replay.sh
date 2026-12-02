#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
read -r candidate _ <lazy-label-server-build.pin
read -r control _ <range-dual-server-build.pin
./greptime-lazy-label-server --version | grep -Fxq "commit: $candidate"
./greptime-range-dual-server --version | grep -Fxq "commit: $control"
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path
prior="$base-range-dual"
pass=() reverse=()
for role in label-control label-candidate; do
    pass+=("$base-$role")
    reverse=("$base-$role-reverse" "${reverse[@]}")
    for suffix in '' -reverse; do
        dir="$base-$role$suffix"
        mkdir -p "$dir"
        ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
        cp "$prior$suffix/toggles.json" "$dir/toggles.json"
    done
done
"$runner" scan-queries-lazy-label-server.py "${pass[@]}" --coverage
python3 verify-current-coverage.py "$prior" "${pass[@]}"
for dir in "${pass[@]}"; do
    rg -q '^selector_result_cache_size\s*=\s*"0B"' "$dir/effective-config.toml"
    rg -q '^range_result_cache_size\s*=\s*"0B"' "$dir/effective-config.toml"
    jq -e 'index("decoded_float_cache") | not' "$dir/toggles.json" >/dev/null
done
"$runner" scan-queries-lazy-label-server.py "${pass[@]}" --only 7 9 10 11
"$runner" scan-queries-lazy-label-server.py "${reverse[@]}" --only 7 9 10 11
python3 summarize-lazy-label-server.py --queries 7 9 10 11 >lazy-label-server-summary.md
"$runner" scan-queries-lazy-label-server.py "${pass[@]}" --only 7 9 10 11 --cpu 4
"$runner" scan-queries-lazy-label-server.py "${pass[@]}" --profile 7 9 10 11
python3 summarize-lazy-label-cpu.py >lazy-label-server-cpu.md
