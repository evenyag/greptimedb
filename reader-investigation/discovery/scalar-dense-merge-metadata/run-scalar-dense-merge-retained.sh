#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
export MITO_BENCH_CANONICAL_SAMPLE_KEYS=1
export MITO_BENCH_BORROW_PREFETCHED_COLUMNS=1 MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS=1
region=${1:-value-sequences-constant-fixture/db-data/data/greptime/public/1024/1024_0000000000/data}
inventory=${2:-flat-raw-merge-constant-files.json}
for table in 1036 1126; do
    for arm in arrow scalar scalar arrow; do
        if [[ "$arm" == scalar ]]; then
            export MITO_BENCH_SCALAR_PUT_MERGE=1
        else
            unset MITO_BENCH_SCALAR_PUT_MERGE
        fi
        printf 'table %s arm %s\n' "$table" "$arm"
        ./scalar-dense-merge-retained "$region" "$table" "$inventory"
    done
done
