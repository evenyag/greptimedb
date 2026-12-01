#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
unset GREPTIME_NARTHEX_CACHE_LOAD_WORKERS
read -r candidate _ <dense-window-server-build.pin
read -r control _ <index-cache-next-build.pin
./greptime-dense-window-server --version | grep -Fxq "commit: $candidate"
./greptime-index-cache-next --version | grep -Fxq "commit: $control"
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
prior=merge-disjoint-indexed-discovery-dedup-next-combined
base=merge-disjoint-indexed-discovery-dedup-dense-window
for role in control combined control-reverse combined-reverse control-profile combined-profile; do
    dir="$base-$role"
    mkdir -p "$dir"
    ln -sfn ../value-sequences-constant-fixture/db-data "$dir/db-data"
    flags=$(jq -c . "$prior/toggles.json")
    if [[ "$role" == *-profile ]]; then
        flags=$(jq -c '. + ["scan_substages"]' <<<"$flags")
    fi
    printf '%s\n' "$flags" >"$dir/toggles.json"
done
"$runner" scan-queries-dense-window-server.py "$base-control" "$base-combined" --coverage
python3 verify-current-coverage.py "$prior" "$base-control" "$base-combined"
"$runner" scan-queries-dense-window-server.py "$base-control" "$base-combined"
"$runner" scan-queries-dense-window-server.py "$base-combined-reverse" "$base-control-reverse"
"$runner" scan-queries-dense-window-server.py "$base-control-profile" "$base-combined-profile" --only 3 5 10 11 --cold-stages 830 --stage-warmups 3
"$runner" scan-queries-dense-window-server.py "$base-control-profile" "$base-combined-profile" --only 3 5 10 11 --cold-stages 831
"$runner" scan-queries-dense-window-server.py "$base-control" "$base-combined" --only 3 5 10 11 --cpu 4
python3 summarize-dense-window-server.py >dense-window-server-summary.md
"$runner" scan-queries-dense-window-server.py "$base-control-profile" "$base-combined-profile" --profile 3 11
python3 summarize-dense-window-cpu-profiles.py >dense-window-server-cpu-profile-summary.md
