#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path-sum
for role in original compacted; do
 src="$base-$role-copy"
 dst="$src-profile"
 mkdir -p "$dst"
 ln -sfn "$(readlink "$src/db-data")" "$dst/db-data"
 jq -c '. + ["scan_substages"]' "$src/toggles.json" >"$dst/toggles.json"
 "$runner" scan-queries-compacted-fixture.py "$dst" --only 10 11 --cold-stages 862 --stage-warmups 3
done
