#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
arm=merge-disjoint-indexed-discovery-dedup-fast-path-sum-candidate
mkdir -p "$arm-profile"
ln -sfn ../value-sequences-constant-fixture/db-data "$arm-profile/db-data"
jq -c '. + ["scan_substages"]' "$arm/toggles.json" >"$arm-profile/toggles.json"
for target in "$arm" "$arm-profile"; do
    "$runner" scan-queries-dense-sum-server.py "$target" --only 10 11 --cold-stages 840
    "$runner" scan-queries-dense-sum-server.py "$target" --only 10 11 --cold-stages 841 --stage-warmups 3
done
