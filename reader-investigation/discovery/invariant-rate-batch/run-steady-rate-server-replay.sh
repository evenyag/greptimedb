#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
read -r candidate _ <steady-rate-server-build.pin
read -r control _ <range-dual-server-build.pin
./greptime-steady-rate-server --version | grep -Fxq "commit: $candidate"
./greptime-range-dual-server --version | grep -Fxq "commit: $control"
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path
prior="$base-range-dual"
pass=() reverse=()
for role in steady-control steady-candidate; do
    pass+=("$base-$role")
    reverse=("$base-$role-reverse" "${reverse[@]}")
    for suffix in '' -reverse; do
        dir="$base-$role$suffix"
        mkdir -p "$dir"
        ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
        cp "$prior$suffix/toggles.json" "$dir/toggles.json"
    done
done
"$runner" scan-queries-steady-rate-server.py "${pass[@]}" --coverage
python3 verify-current-coverage.py "$prior" "${pass[@]}"
for dir in "${pass[@]}"; do
    rg -q '^selector_result_cache_size\s*=\s*"0B"' "$dir/effective-config.toml"
    rg -q '^range_result_cache_size\s*=\s*"0B"' "$dir/effective-config.toml"
    jq -e 'index("decoded_float_cache") | not' "$dir/toggles.json" >/dev/null
done
"$runner" scan-queries-steady-rate-server.py "${pass[@]}"
"$runner" scan-queries-steady-rate-server.py "${reverse[@]}"
python3 summarize-steady-rate-server.py --queries $(seq 1 12) >steady-rate-server-summary.md
"$runner" scan-queries-steady-rate-server.py "${pass[@]}" --only 10 11 --cpu 4
"$runner" scan-queries-steady-rate-server.py "${pass[@]}" --profile 10 11
