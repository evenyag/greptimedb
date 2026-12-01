#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path
for role in range-control range-dual; do
    for suffix in -full -full-reverse; do
        dir="$base-$role$suffix"
        mkdir -p "$dir"
        ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
        cp "$base-$role/toggles.json" "$dir/toggles.json"
    done
done
"$runner" scan-queries-range-dual-server.py "$base-range-control-full" "$base-range-dual-full"
"$runner" scan-queries-range-dual-server.py "$base-range-dual-full-reverse" "$base-range-control-full-reverse"
python3 summarize-range-dual-server.py --full --queries $(seq 1 12) >range-dual-full-server-summary.md
