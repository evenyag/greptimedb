#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while tmux has-session -t =narthex-shuffle-uninstrumented 2>/dev/null; do sleep 3; done
exec 9>../../benchmark-vm.lock
flock 9
test "$(cat shuffle-rate-uninstrumented-profiles.exit)" = 0
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-shuffle-rate
for role in control combined-original combined; do
    flags="$base-$role-profile/toggles.json"
    jq -e 'index("scan_substages") != null' "$flags" >/dev/null
    "$runner" scan-queries-shuffle-rate-server.py "$base-$role" "$base-$role-profile" --only 3 11 --cpu 984
done
