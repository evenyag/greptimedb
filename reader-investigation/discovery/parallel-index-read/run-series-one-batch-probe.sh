#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
python3 prepare-series-one-batch-probe.py
python3 build-series-one-batch-probe.py
r=value-sequences-constant-fixture/db-data/data/greptime/public/1024/1024_0000000000/data
for table in 1036 1126; do
    ./series-one-batch-probe "$r" "$table" discovery-series-files.json >"series-one-batch-$table.log"
done
