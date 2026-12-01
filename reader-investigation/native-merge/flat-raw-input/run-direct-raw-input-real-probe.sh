#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while [[ ! -f direct-raw-input-check.exit ]]; do
    tmux has-session -t narthex-direct-raw-input-check || exit 1
    sleep 3
done
test "$(cat direct-raw-input-check.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
test "$(cat direct-raw-input-check.exit)" = 0
python3 build-direct-raw-input-real-probe.py
export MITO_BENCH_BORROW_PREFETCHED_COLUMNS=1 MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS=1
region=value-codecs-full-fixture/db-data/data/greptime/public/1024/1024_0000000000/data
for table in 1036 1126; do
    ./direct-raw-input-real-probe "$region" "$table" flat-raw-merge-files.json >"direct-raw-input-real-probe-$table.log"
done
