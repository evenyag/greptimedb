#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path
prior="$base-sum-candidate"
for role in sum-original-copy sum-compacted-copy; do
    fixture=value-sequences-constant-fixture
    if [[ "$role" == sum-compacted-copy ]]; then fixture=dense-sum-compacted-query-fixture; fi
    for suffix in '' -reverse; do
        dir="$base-$role$suffix"
        mkdir -p "$dir"
        ln -sfn "../$fixture/db-data" "$dir/db-data"
        cp "$prior$suffix/toggles.json" "$dir/toggles.json"
    done
done
original="$base-sum-original-copy"
compacted="$base-sum-compacted-copy"
"$runner" scan-queries-compacted-fixture.py "$original" "$compacted" --coverage
python3 verify-current-coverage.py "$prior" "$original" "$compacted"
"$runner" scan-queries-compacted-fixture.py "$original" "$compacted"
"$runner" scan-queries-compacted-fixture.py "$compacted-reverse" "$original-reverse"
python3 summarize-compacted-fixture.py --queries $(seq 1 12) >compacted-fixture-summary.md
"$runner" scan-queries-compacted-fixture.py "$original" "$compacted" --only 3 5 10 11 --cold-stages 860
"$runner" scan-queries-compacted-fixture.py "$original" "$compacted" --only 3 5 10 11 --cold-stages 861 --stage-warmups 3
