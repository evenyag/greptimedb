#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path
prior="$base-sum-candidate"
control="$base-raw-chain-cost-control"
candidate="$base-raw-chain-cost-candidate"
prepare() {
    mkdir -p "$1"
    ln -sfn ../value-sequences-constant-fixture/db-data "$1/db-data"
    cp "$prior/toggles.json" "$1/toggles.json"
}
profile() {
    local arm="$1"
    "$runner" scan-queries-raw-chain-cost.py "$arm" --cold-stages 880
    "$runner" scan-queries-raw-chain-cost.py "$arm" --cold-stages 881 --stage-warmups 3
    "$runner" scan-queries-raw-chain-cost.py "$arm" --cpu 4
    "$runner" scan-queries-raw-chain-cost.py "$arm" --profile $(seq 1 12)
    "$runner" scan-queries-raw-chain-cost.py "$arm" --explain $(seq 1 12)
}
if [[ "${1:-}" == "--baseline-only" ]]; then
    prepare "$control"
    profile "$control"
    exit
fi
read -r pin _ <raw-chain-candidate-build.pin
./greptime-raw-chain-candidate --version | grep -Fxq "commit: $pin"
for arm in "$control" "$candidate" "$control-reverse" "$candidate-reverse"; do prepare "$arm"; done
"$runner" scan-queries-raw-chain-cost.py "$control" "$candidate" --coverage
python3 verify-current-coverage.py "$prior" "$control" "$candidate"
for arm in "$control" "$candidate"; do
    rg -q '^selector_result_cache_size\s*=\s*"0B"' "$arm/effective-config.toml"
    rg -q '^range_result_cache_size\s*=\s*"0B"' "$arm/effective-config.toml"
    jq -e 'index("decoded_float_cache") | not' "$arm/toggles.json" >/dev/null
done
"$runner" scan-queries-raw-chain-cost.py "$control" "$candidate"
"$runner" scan-queries-raw-chain-cost.py "$candidate-reverse" "$control-reverse"
python3 summarize-raw-chain-latency.py --queries $(seq 1 12) >raw-chain-latency.md
profile "$candidate"
profile "$control"
python3 summarize-raw-chain-full-cost.py \
    --classifier scan-benchmark-evidence/reader-investigation/discovery/scan-fast-path-server/summarize-key-join-framing.py \
    >raw-chain-full-cost.md
python3 compare-raw-chain-vm-cpu.py "$candidate" \
    scan-benchmark-evidence/reader-investigation/discovery/six-sst-full-query-cost/raw/vm-all-query-cost \
    >raw-chain-vm-cpu.md
