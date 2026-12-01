#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while [[ ! -f packed-sequence-retry.exit ]]; do
    tmux has-session -t narthex-packed-sequence-retry || exit 1
    sleep 4
done
# The standalone build can link the merge probe even if the independent SST
# comparison subsequently reports a result mismatch.
exec 9>../../benchmark-vm.lock
flock 9
python3 build-flat-raw-merge-real-probe.py
export MITO_BENCH_FLAT_DIRECT_DEDUP=1 MITO_BENCH_FLAT_MERGE_TYPED_GATHER=1
export MITO_BENCH_FLAT_MERGE_KEY_RUNS=1 MITO_BENCH_FLAT_MERGE_RUNS=1
export MITO_BENCH_FLAT_MERGE_DISJOINT_BATCHES=1 MITO_BENCH_BORROW_PREFETCHED_COLUMNS=1
export MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS=1
region=value-codecs-full-fixture/db-data/data/greptime/public/1024/1024_0000000000/data
python3 - <<'PY'
import json
from pathlib import Path
files = {f["file_id"]: f for f in json.loads(Path("native-stream-merge-codec-files.json").read_text())}
files.update({f["file_id"]: f for f in json.loads(Path("value-codecs-full-fixture/recoded-files.json").read_text())})
Path("flat-raw-merge-files.json").write_text(json.dumps(list(files.values())))
PY
for table in 1036 1126; do
    ./flat-raw-merge-real-probe "$region" "$table" flat-raw-merge-files.json >"flat-raw-merge-real-probe-$table.log"
done
