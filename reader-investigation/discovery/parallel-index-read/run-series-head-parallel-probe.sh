#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
env NARTHEX_PROBE_REUSE_RLIB=1 python3 build-series-head-parallel-probe.py
r=value-sequences-constant-fixture/db-data/data/greptime/public/1024/1024_0000000000/data
for table in 1036 1126; do
    ./series-head-parallel-probe "$r" "$table" discovery-series-files.json >"series-head-parallel-$table.log"
done
