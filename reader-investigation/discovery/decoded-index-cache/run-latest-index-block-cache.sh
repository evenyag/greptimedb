#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
prior=merge-disjoint-indexed-discovery-dedup-combined
stem=merge-disjoint-indexed-discovery-dedup-index-cache
for suffix in '' -reverse; do
    for role in control blocks; do
        dir="$stem-$role$suffix"
        mkdir -p "$dir"
        ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
        flags=$(jq -c . "$prior/toggles.json")
        if [[ "$role" != control ]]; then flags=$(jq -c '. + ["decoded_index_columns"]' <<< "$flags"); fi
        if [[ "$role" == blocks ]]; then flags=$(jq -c '. + ["decoded_index_blocks"]' <<< "$flags"); fi
        printf '%s\n' "$flags" >"$dir/toggles.json"
    done
done
"$p" scan-queries-discovery-dedup.py "$stem-control" "$stem-blocks" --coverage
python3 verify-current-coverage.py "$prior" "$stem-control" "$stem-blocks"
"$p" scan-queries-discovery-dedup.py "$stem-control" "$stem-blocks" --only 5 6 11
"$p" scan-queries-discovery-dedup.py "$stem-blocks-reverse" "$stem-control-reverse" --only 5 6 11
for role in control blocks; do
    flags="$stem-$role/toggles.json"
    jq -c '. + ["scan_substages"]' "$flags" >"$flags.tmp"
    mv "$flags.tmp" "$flags"
done
"$p" scan-queries-discovery-dedup.py "$stem-control" "$stem-blocks" --only 5 6 11 --cold-stages 822 --stage-warmups 3
"$p" scan-queries-discovery-dedup.py "$stem-control" "$stem-blocks" --only 5 6 11 --cpu 3
