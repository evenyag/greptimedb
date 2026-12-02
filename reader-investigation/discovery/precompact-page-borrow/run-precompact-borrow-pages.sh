#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-fast-path
prior="$base-sum-candidate"
for arm in borrow-control borrow-pages; do
 for suffix in '' -reverse; do
    dst="$base-$arm$suffix"
    mkdir -p "$dst"
    ln -sfn ../value-sequences-constant-fixture/db-data "$dst/db-data"
    if [[ "$arm" == borrow-pages ]]; then
        jq -c '. + ["dense_borrow_pages"]' "$prior$suffix/toggles.json" >"$dst/toggles.json"
    else
        cp "$prior$suffix/toggles.json" "$dst/toggles.json"
    fi
 done
done
"$runner" scan-queries-borrow-pages.py "$base-borrow-control" "$base-borrow-pages" --coverage
python3 verify-current-coverage.py "$prior" "$base-borrow-control" "$base-borrow-pages"
"$runner" scan-queries-borrow-pages.py "$base-borrow-control" "$base-borrow-pages" --only 3 5 10 11
"$runner" scan-queries-borrow-pages.py "$base-borrow-pages-reverse" "$base-borrow-control-reverse" --only 3 5 10 11
python3 summarize-borrow-pages.py --queries 3 5 10 11 >precompact-borrow-pages-summary.md
"$runner" scan-queries-borrow-pages.py "$base-borrow-control" "$base-borrow-pages" --only 10 11 --cold-stages 870 --stage-warmups 3
