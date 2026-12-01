#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
python3 prepare-discovery-dedup-probe.py
python3 build-discovery-dedup-probe.py
region=value-sequences-constant-fixture/db-data/data/greptime/public/1024/1024_0000000000/data
for table in 1036 1126; do
    ./discovery-dedup-probe "$region" "$table" discovery-series-files.json >"discovery-dedup-probe-$table.log"
done
