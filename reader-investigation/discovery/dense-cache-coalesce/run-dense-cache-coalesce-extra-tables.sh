#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
export MITO_BENCH_RAW_FLOAT_BUILDER=1 MITO_BENCH_RAW_FLOAT_BULK=1 MITO_BENCH_CANONICAL_SAMPLE_KEYS=1
export MITO_BENCH_BORROW_PREFETCHED_COLUMNS=1 MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS=1
region=value-sequences-constant-fixture/db-data/data/greptime/public/1024/1024_0000000000/data
for table in 1037 1040; do
    for arm in ordered coalesced coalesced ordered; do
        label=control
        if [[ "$arm" == coalesced ]]; then label=ordered; fi
        printf 'table %s arm %s\n' "$table" "$label"
        "./dense-offset-scan-$arm" "$region" "$table" flat-raw-merge-constant-files.json
    done
done
