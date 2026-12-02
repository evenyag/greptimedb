#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
source=value-sequences-constant-fixture/db-data
work=dense-sum-compacted-query-fixture
test -d "$source" && test ! -e "$work"
input_bytes=$(du -sB1 "$source" | cut -f1)
available=$(df -B1 --output=avail . | tail -1)
test "$available" -gt "$((2 * input_bytes))"
mkdir "$work"
cp -a --sparse=always "$source" "$work/db-data"
"$runner" compact-dense-query-copy.py
