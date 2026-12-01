#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
test "$(cat stage-shuffled-float-fixture.exit)" = 0
test "$(cat key-join-server-replay.exit)" = 0
read -r candidate _ <shuffle-rate-server-build.pin
read -r control _ <key-join-server-build.pin
./greptime-shuffle-rate-server --version | grep -Fxq "commit: $candidate"
./greptime-key-join-server --version | grep -Fxq "commit: $control"
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
prior=merge-disjoint-indexed-discovery-dedup-key-join-combined
base=merge-disjoint-indexed-discovery-dedup-shuffle-rate
for role in control combined-original combined control-reverse combined-original-reverse combined-reverse control-profile combined-original-profile combined-profile; do
    dir="$base-$role"
    mkdir -p "$dir"
    fixture=value-sequences-constant-fixture
    case "$role" in combined|combined-reverse|combined-profile) fixture=shuffled-float-query-fixture;; esac
    ln -sfn "../$fixture/db-data" "$dir/db-data"
    flags=$(jq -c . "$prior/toggles.json")
    if [[ "$role" == *-profile ]]; then flags=$(jq -c '. + ["scan_substages"]' <<<"$flags"); fi
    printf '%s\n' "$flags" >"$dir/toggles.json"
done
"$runner" scan-queries-shuffle-rate-server.py "$base-control" "$base-combined-original" "$base-combined" --coverage
python3 verify-current-coverage.py "$prior" "$base-control" "$base-combined-original" "$base-combined"
"$runner" scan-queries-shuffle-rate-server.py "$base-control" "$base-combined-original" "$base-combined"
"$runner" scan-queries-shuffle-rate-server.py "$base-combined-reverse" "$base-combined-original-reverse" "$base-control-reverse"
"$runner" scan-queries-shuffle-rate-server.py "$base-control-profile" "$base-combined-original-profile" "$base-combined-profile" --only 3 5 10 11 --cold-stages 830 --stage-warmups 3
"$runner" scan-queries-shuffle-rate-server.py "$base-control-profile" "$base-combined-original-profile" "$base-combined-profile" --only 3 5 10 11 --cold-stages 831
"$runner" scan-queries-shuffle-rate-server.py "$base-control" "$base-combined-original" "$base-combined" --only 3 5 10 11 --cpu 4
"$runner" scan-queries-shuffle-rate-server.py "$base-control-profile" "$base-combined-original-profile" "$base-combined-profile" --profile 3 11
python3 summarize-shuffle-rate-server.py >shuffle-rate-server-summary.md
python3 summarize-shuffle-rate-cpu-profiles.py >shuffle-rate-server-cpu-profile-summary.md
