#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
ref=merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate
stem=merge-disjoint-indexed-discovery-dedup-reference-ipc
for suffix in '' -reverse; do
    for role in control cache; do
        dir="$stem-$role$suffix"
        mkdir -p "$dir"
        ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
        flags=$(jq -c . "$ref/toggles.json")
        if [[ "$role" == cache ]]; then
            flags=$(jq -c '. + ["ipc_page_cache"]' <<< "$flags")
        fi
        printf '%s\n' "$flags" >"$dir/toggles.json"
    done
done
"$p" scan-queries-discovery-dedup.py "$stem-control" "$stem-cache" --only 6 7
"$p" scan-queries-discovery-dedup.py "$stem-cache-reverse" "$stem-control-reverse" --only 6 7
for role in control cache; do
    pth="$stem-$role/toggles.json"
    jq -c '. + ["scan_substages"]' "$pth" >"$pth.tmp"
    mv "$pth.tmp" "$pth"
done
"$p" scan-queries-discovery-dedup.py "$stem-control" "$stem-cache" --only 6 7 --cold-stages 811 --stage-warmups 3
