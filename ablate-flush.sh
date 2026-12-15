set -euo pipefail
bin=$1
export FLUSH_DISK=1 FLUSH_RUNS=9
for path in Both BulkBoth; do
    for mode in full upper; do
        unset SP_UPPER
        if [[ "$mode" == upper ]]; then export SP_UPPER=1; fi
        mkdir -p "$mode"
        export FLUSH_CASES="$path"
        SP_CASE=10000,1000,1000,10,disjoint,repeat "$bin" bench_narthex_flush --ignored --nocapture >"$mode/disk-$path-sparse.flush" 2>&1
        "$bin" bench_narthex_flush --ignored --nocapture >"$mode/disk-$path-replay.flush" 2>&1
    done
done
