#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
test "$(cat shuffle-rate-server-replay.exit)" = 0
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-shuffle-rate
arms=("$base-control" "$base-combined-original" "$base-combined")
for arm in "${arms[@]}"; do
    jq -e 'index("scan_substages") | not' "$arm/toggles.json" >/dev/null
done
"$runner" scan-queries-shuffle-rate-server.py "${arms[@]}" --only 3 11 --profile 3 11
