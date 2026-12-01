#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
unset GREPTIME_NARTHEX_CACHE_LOAD_WORKERS
read -r sha _ <index-cache-next-build.pin
./greptime-index-cache-next --version | grep -Fxq "commit: $sha"
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
prior=merge-disjoint-indexed-discovery-dedup-combined
s=merge-disjoint-indexed-discovery-dedup-next
for role in control combined cache-only head-only columns-check control-reverse combined-reverse control-profile combined-profile; do
    dir="$s-$role"
    mkdir -p "$dir"
    ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
    flags=$(jq -c . "$prior/toggles.json")
    case "$role" in
        combined*|cache-only)
            flags=$(jq -c '. + ["decoded_index_columns", "decoded_index_blocks"]' <<<"$flags")
            ;;
        columns-check)
            flags=$(jq -c '. + ["decoded_index_columns"]' <<<"$flags")
            ;;
    esac
    if [[ "$role" == combined* || "$role" == head-only ]]; then
        flags=$(jq -c '. + ["prefetch_series_index_head"]' <<<"$flags")
    fi
    if [[ "$role" == *-profile ]]; then
        flags=$(jq -c '. + ["scan_substages"]' <<<"$flags")
    fi
    printf '%s\n' "$flags" >"$dir/toggles.json"
done
"$p" scan-queries-index-cache-next.py "$s-control" "$s-combined" "$s-cache-only" "$s-head-only" "$s-columns-check" --coverage
python3 verify-current-coverage.py "$prior" "$s-control" "$s-combined" "$s-cache-only" "$s-head-only" "$s-columns-check"
"$p" scan-queries-index-cache-next.py "$s-columns-check" "$s-combined" --only 7 --concurrent-check 4
env GREPTIME_NARTHEX_CACHE_LOAD_WORKERS=1 "$p" scan-queries-index-cache-next.py "$s-columns-check" "$s-combined" --only 7 --concurrent-check 4
"$p" scan-queries-index-cache-next.py "$s-control" "$s-combined"
"$p" scan-queries-index-cache-next.py "$s-combined-reverse" "$s-control-reverse"
"$p" scan-queries-index-cache-next.py "$s-cache-only" "$s-head-only" --only 5 6 7 11
"$p" scan-queries-index-cache-next.py "$s-control-profile" "$s-combined-profile" --only 3 5 6 7 10 11 --cold-stages 830 --stage-warmups 3
"$p" scan-queries-index-cache-next.py "$s-control-profile" "$s-combined-profile" --only 3 5 6 7 10 11 --cold-stages 831
"$p" scan-queries-index-cache-next.py "$s-control" "$s-combined" --only 3 5 6 7 10 11 --cpu 4
python3 summarize-index-cache-next.py >index-cache-next-summary.md
"$p" scan-queries-index-cache-next.py "$s-control-profile" "$s-combined-profile" --profile 3
