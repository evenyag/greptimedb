#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path
for role in parallel-2 parallel-4; do
    for suffix in '' -reverse; do
        dir="$base-$role$suffix"
        mkdir -p "$dir"
        ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
        cp "$base-steady-candidate$suffix/toggles.json" "$dir/toggles.json"
    done
done
"$runner" scan-queries-steady-parallelism.py "$base-parallel-4" "$base-parallel-2" --coverage
python3 verify-current-coverage.py "$base-steady-candidate" "$base-parallel-4" "$base-parallel-2"
"$runner" scan-queries-steady-parallelism.py "$base-parallel-4" "$base-parallel-2" --only 3 5 10 11
"$runner" scan-queries-steady-parallelism.py "$base-parallel-2-reverse" "$base-parallel-4-reverse" --only 3 5 10 11
python3 summarize-steady-parallelism.py --queries 3 5 10 11 >steady-parallelism-summary.md
