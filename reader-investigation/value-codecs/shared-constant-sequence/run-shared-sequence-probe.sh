#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
python3 build-shared-sequence-probe.py
unset MITO_BENCH_REUSE_READ_AHEAD MITO_BENCH_SHARE_CONSTANT_SEQUENCES
export MITO_BENCH_RAW_FLOAT_BUILDER=1 MITO_BENCH_RAW_FLOAT_BULK=1
export MITO_BENCH_CANONICAL_SAMPLE_KEYS=1
export MITO_BENCH_BORROW_PREFETCHED_COLUMNS=1 MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS=1
region=value-sequences-constant-fixture/db-data/data/greptime/public/1024/1024_0000000000/data
for table in 1036 1126; do
    for run in control-1 candidate-1 candidate-2 control-2; do
        args=(./shared-sequence-probe "$region" "$table" flat-raw-merge-constant-files.json)
        if [[ "$run" == candidate* ]]; then
            args=(env MITO_BENCH_SHARE_CONSTANT_SEQUENCES=1 "${args[@]}")
        fi
        "${args[@]}" >"shared-sequence-probe-$table-$run.log"
    done
done
