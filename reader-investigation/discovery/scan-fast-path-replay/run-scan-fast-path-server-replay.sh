#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
read -r candidate _ <scan-fast-path-server-build.pin
read -r baseline _ <shuffle-rate-server-build.pin
./greptime-scan-fast-path-server --version | grep -Fxq "commit: $candidate"
./greptime-shuffle-rate-server --version | grep -Fxq "commit: $baseline"
python3 check-legacy-varint-binary.py greptime-scan-fast-path-server --expected-calls 0 \
    --assembly scan-fast-path-legacy-varint.asm >scan-fast-path-legacy-varint.log
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
prior=merge-disjoint-indexed-discovery-dedup-shuffle-rate-combined-original
base=merge-disjoint-indexed-discovery-dedup-fast-path
roles=(baseline varint typed typed-scalar rewritten)
pass=() reverse=() profile=()
for role in "${roles[@]}"; do
    pass+=("$base-$role")
    reverse=("$base-$role-reverse" "${reverse[@]}")
    profile+=("$base-$role-profile")
    for suffix in '' -reverse -profile; do
        dir="$base-$role$suffix"
        mkdir -p "$dir"
        fixture=value-sequences-constant-fixture
        flags=$(jq -c . "$prior/toggles.json")
        if [[ "$role" == varint ]]; then flags=$(jq -c '. + ["frame_fallback"]' <<<"$flags"); fi
        if [[ "$role" == typed-scalar || "$role" == rewritten ]]; then flags=$(jq -c '. + ["scalar_put"]' <<<"$flags"); fi
        if [[ "$role" == rewritten ]]; then fixture=shuffled-float-query-fixture; fi
        if [[ "$suffix" == -profile ]]; then flags=$(jq -c '. + ["scan_substages"]' <<<"$flags"); fi
        ln -sfn "../$fixture/db-data" "$dir/db-data"
        printf '%s\n' "$flags" >"$dir/toggles.json"
    done
done
"$runner" scan-queries-fast-path-server.py "${pass[@]}" --coverage
python3 verify-current-coverage.py "$prior" "${pass[@]}"
for dir in "${pass[@]}"; do
    rg -q '^selector_result_cache_size\s*=\s*"0B"' "$dir/effective-config.toml"
    rg -q '^range_result_cache_size\s*=\s*"0B"' "$dir/effective-config.toml"
    jq -e 'index("decoded_float_cache") | not' "$dir/toggles.json" >/dev/null
done
"$runner" scan-queries-fast-path-server.py "${pass[@]}"
"$runner" scan-queries-fast-path-server.py "${reverse[@]}"
"$runner" scan-queries-fast-path-server.py "${profile[@]}" --only 3 11 --cold-stages 830 --stage-warmups 3
"$runner" scan-queries-fast-path-server.py "${profile[@]}" --only 3 11 --cold-stages 831
"$runner" scan-queries-fast-path-server.py "${pass[@]}" --only 3 11 --cpu 4
"$runner" scan-queries-fast-path-server.py "${profile[@]}" --profile 3 11
python3 summarize-scan-fast-path-server.py >scan-fast-path-server-summary.md
