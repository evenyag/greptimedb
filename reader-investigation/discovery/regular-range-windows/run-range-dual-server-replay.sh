#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
read -r candidate _ <range-dual-server-build.pin
read -r control _ <scan-fast-path-server-build.pin
./greptime-range-dual-server --version | grep -Fxq "commit: $candidate"
./greptime-scan-fast-path-server --version | grep -Fxq "commit: $control"
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path
prior="$base-typed-scalar"
pass=() reverse=() profile=()
for role in range-control range-dual; do
    pass+=("$base-$role")
    reverse=("$base-$role-reverse" "${reverse[@]}")
    profile+=("$base-$role-profile")
    for suffix in '' -reverse -profile; do
        dir="$base-$role$suffix"
        mkdir -p "$dir"
        ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
        cp "$prior$suffix/toggles.json" "$dir/toggles.json"
    done
done
"$runner" scan-queries-range-dual-server.py "${pass[@]}" --coverage
python3 verify-current-coverage.py "$prior" "${pass[@]}"
for dir in "${pass[@]}"; do
    rg -q '^selector_result_cache_size\s*=\s*"0B"' "$dir/effective-config.toml"
    rg -q '^range_result_cache_size\s*=\s*"0B"' "$dir/effective-config.toml"
    jq -e 'index("decoded_float_cache") | not' "$dir/toggles.json" >/dev/null
done
"$runner" scan-queries-range-dual-server.py "${pass[@]}" --only 3 11
"$runner" scan-queries-range-dual-server.py "${reverse[@]}" --only 3 11
"$runner" scan-queries-range-dual-server.py "${profile[@]}" --only 3 11 --cold-stages 830 --stage-warmups 3
"$runner" scan-queries-range-dual-server.py "${pass[@]}" --only 3 11 --cpu 4
"$runner" scan-queries-range-dual-server.py "${pass[@]}" --profile 3 11
python3 summarize-range-dual-server.py >range-dual-server-summary.md
