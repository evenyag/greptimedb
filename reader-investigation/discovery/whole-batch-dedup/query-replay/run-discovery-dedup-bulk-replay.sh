#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
read -r sha _ <discovery-dedup-bulk-build.pin
./greptime-discovery-dedup-bulk --version | grep -Fxq "commit: $sha"
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
ref=merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate
base=merge-disjoint-indexed-discovery-dedup
for suffix in '' -reverse -profile; do
    for arm in reference bulk combined; do
        dir="$base-$arm$suffix"
        mkdir -p "$dir"
        ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
        flags=$(jq -c . "$ref/toggles.json")
        if [[ "$arm" == combined ]]; then
            flags=$(jq -c '. + ["dedup_discovery_batches"]' <<< "$flags")
        fi
        if [[ "$suffix" == -profile ]]; then
            flags=$(jq -c '. + ["scan_substages"]' <<< "$flags")
        fi
        printf '%s\n' "$flags" >"$dir/toggles.json"
    done
done
"$p" scan-queries-discovery-dedup.py "$base-reference" "$base-bulk" "$base-combined" --coverage
python3 verify-current-coverage.py "$ref" "$base-reference" "$base-bulk" "$base-combined"
"$p" scan-queries-discovery-dedup.py "$base-reference-profile" "$base-bulk-profile" "$base-combined-profile" --only 5 11 --cold-stages 805 --stage-warmups 3
python3 verify-discovery-dedup-routing.py "$base-reference-profile" "$base-bulk-profile" "$base-combined-profile"
"$p" scan-queries-discovery-dedup.py "$base-reference" "$base-bulk" "$base-combined"
"$p" scan-queries-discovery-dedup.py "$base-combined-reverse" "$base-bulk-reverse" "$base-reference-reverse"
