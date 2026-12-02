#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while tmux has-session -t =narthex-steady-rate-refs 2>/dev/null; do sleep 5; done
test "$(cat steady-rate-refreshed-references.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path
for role in steady-control steady-candidate; do
    for suffix in '' -reverse; do
        dir="$base-$role-repeat$suffix"
        mkdir -p "$dir"
        ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
        cp "$base-$role$suffix/toggles.json" "$dir/toggles.json"
    done
done
"$runner" scan-queries-steady-rate-server.py "$base-steady-control-repeat" "$base-steady-candidate-repeat" --only 3 5 6 10 11
"$runner" scan-queries-steady-rate-server.py "$base-steady-candidate-repeat-reverse" "$base-steady-control-repeat-reverse" --only 3 5 6 10 11
