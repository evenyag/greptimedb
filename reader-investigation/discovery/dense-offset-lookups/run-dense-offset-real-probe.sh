#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
reader=src/mito2/src/series_index/samples/reader.rs
source="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/source"
git -C "$source" show "HEAD:$reader" >"dense-offset-probe-source/$reader"
python3 build-dense-offset-real-probe.py control
cp dense-offset-reader-candidate.rs "dense-offset-probe-source/$reader"
python3 build-dense-offset-real-probe.py ordered
exec 9>../../benchmark-vm.lock
flock 9
export MITO_BENCH_RAW_FLOAT_BUILDER=1 MITO_BENCH_RAW_FLOAT_BULK=1 MITO_BENCH_CANONICAL_SAMPLE_KEYS=1
export MITO_BENCH_BORROW_PREFETCHED_COLUMNS=1 MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS=1
region=value-sequences-constant-fixture/db-data/data/greptime/public/1024/1024_0000000000/data
for table in 1036 1126; do
    for arm in control ordered ordered control; do
        printf 'table %s arm %s\n' "$table" "$arm"
        "./dense-offset-scan-$arm" "$region" "$table" flat-raw-merge-constant-files.json
    done
done
