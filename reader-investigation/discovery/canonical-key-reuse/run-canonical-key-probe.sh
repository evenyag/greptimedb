#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
python3 build-canonical-key-probe.py canonical-key
export MITO_BENCH_RAW_FLOAT_BUILDER=1 MITO_BENCH_RAW_FLOAT_BULK=1 MITO_BENCH_CANONICAL_SAMPLE_KEYS=1
export MITO_BENCH_BORROW_PREFETCHED_COLUMNS=1 MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS=1
region=value-sequences-constant-fixture/db-data/data/greptime/public/1024/1024_0000000000/data
for table in 1036 1126 1037 1040; do
    for variant in control reuse reuse control; do
        printf 'table %s variant %s\n' "$table" "$variant"
        if [[ "$variant" == reuse ]]; then
            export MITO_BENCH_REUSE_DISCOVERY_KEY_ON_DECODE=1
        else
            unset MITO_BENCH_REUSE_DISCOVERY_KEY_ON_DECODE
        fi
        ./canonical-key-probe "$region" "$table" flat-raw-merge-constant-files.json
    done
done
