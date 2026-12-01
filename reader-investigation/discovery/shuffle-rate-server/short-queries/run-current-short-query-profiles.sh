#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while tmux has-session -t =narthex-serial-validation 2>/dev/null ||
      tmux has-session -t =narthex-scalar-merge-link 2>/dev/null; do sleep 4; done
exec 9>../../benchmark-vm.lock
flock 9
test "$(cat shuffle-rate-server-replay.exit)" = 0
read -r candidate _ <shuffle-rate-server-build.pin
./greptime-shuffle-rate-server --version | grep -Fxq "commit: $candidate"
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-discovery-dedup-shuffle-rate-combined
"$runner" scan-queries-shuffle-rate-server.py "$base" --cpu 8 --only 1 6 7 12
"$runner" scan-queries-shuffle-rate-server.py "$base-profile" --profile 1 6 7 12
"$runner" scan-queries-shuffle-rate-server.py "$base-profile" --explain 6 7 --only 6 7
