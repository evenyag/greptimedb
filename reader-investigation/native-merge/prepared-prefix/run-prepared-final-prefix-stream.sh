#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while [[ ! -x prepared-final-prefix-stream-probe || ! -s prepared-final-prefix-stream-build.exit ]]; do sleep 5; done
test "$(cat prepared-final-prefix-stream-build.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
export MITO_BENCH_FLAT_DIRECT_DEDUP=1 MITO_BENCH_FLAT_MERGE_TYPED_GATHER=1
export MITO_BENCH_FLAT_MERGE_KEY_RUNS=1 MITO_BENCH_FLAT_MERGE_RUNS=1
export MITO_BENCH_FLAT_MERGE_DISJOINT_BATCHES=1 MITO_BENCH_BORROW_PREFETCHED_COLUMNS=1
export MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS=1
region=mixed-index-coverage/db-data/data/greptime/public/1024/1024_0000000000/data
for table in 1036 1126; do
    ./prepared-final-prefix-stream-probe "$region" "$table" native-stream-merge-mixed-files.json >"prepared-final-prefix-stream-$table.log"
done
