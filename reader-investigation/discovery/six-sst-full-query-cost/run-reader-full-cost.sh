#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path
prior="$base-sum-candidate"
control="$base-reader-cost-control"
candidate="$base-reader-cost-candidate"
prepare() {
    mkdir -p "$1"
    ln -sfn ../value-sequences-constant-fixture/db-data "$1/db-data"
    cp "$prior/toggles.json" "$1/toggles.json"
}
profile() {
    local arm="$1"
    "$runner" scan-queries-reader-full-cost.py "$arm" --cold-stages 880
    "$runner" scan-queries-reader-full-cost.py "$arm" --cold-stages 881 --stage-warmups 3
    "$runner" scan-queries-reader-full-cost.py "$arm" --cpu 4
    "$runner" scan-queries-reader-full-cost.py "$arm" --profile $(seq 1 12)
    "$runner" scan-queries-reader-full-cost.py "$arm" --explain $(seq 1 12)
}
if [[ "${1:-}" == "--baseline-only" ]]; then
    prepare "$control"
    profile "$control"
    exit
fi
read -r pin _ <dense-reader-next-server-build.pin
./greptime-dense-reader-next-server --version | grep -Fxq "commit: $pin"
for arm in "$control" "$candidate" "$control-reverse" "$candidate-reverse"; do prepare "$arm"; done
"$runner" scan-queries-reader-full-cost.py "$control" "$candidate" --coverage
python3 verify-current-coverage.py "$prior" "$control" "$candidate"
for arm in "$control" "$candidate"; do
    rg -q '^selector_result_cache_size\s*=\s*"0B"' "$arm/effective-config.toml"
    rg -q '^range_result_cache_size\s*=\s*"0B"' "$arm/effective-config.toml"
    jq -e 'index("decoded_float_cache") | not' "$arm/toggles.json" >/dev/null
done
"$runner" scan-queries-reader-full-cost.py "$control" "$candidate"
"$runner" scan-queries-reader-full-cost.py "$candidate-reverse" "$control-reverse"
python3 summarize-reader-next-latency.py --queries $(seq 1 12) >reader-next-latency.md
profile "$candidate"
