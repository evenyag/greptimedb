#!/usr/bin/env bash
set -euo pipefail
until test -s flat-merge-key-runs-build.exit; do sleep 5; done
test "$(cat flat-merge-key-runs-build.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
for workload in ordered overlap; do
    args=()
    if [[ "$workload" == overlap ]]; then args+=(--overlap); fi
    for arm in control typed typed control; do
        flags=(MITO_BENCH_FLAT_MERGE_RUNS=1 MITO_BENCH_FLAT_DIRECT_DEDUP=1 MITO_BENCH_FLAT_MERGE_TYPED_GATHER=1)
        if [[ "$arm" == typed ]]; then flags+=(MITO_BENCH_FLAT_MERGE_KEY_RUNS=1); fi
        results=$(env -u MITO_BENCH_FLAT_MERGE_DISJOINT_BATCHES -u MITO_BENCH_FLAT_MERGE_KEY_RUNS "${flags[@]}" ./flat-merge-key-runs "${args[@]}")
        printf '%s %s %s\n' "$workload" "$arm" "$results"
    done
done
