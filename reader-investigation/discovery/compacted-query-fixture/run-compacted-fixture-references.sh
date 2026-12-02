#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while tmux has-session -t =narthex-compacted-query-replay 2>/dev/null; do sleep 5; done
test "$(cat compacted-fixture-replay.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
sudo -n docker inspect --format '{{json .Config.Cmd}}' o11ybench-v6-comparison-vm |
    jq -e 'index("-search.disableCache") != null' >/dev/null
for order in forward reverse; do
    dir="parquet-on-compacted-fixture-reference-$order"
    mkdir -p "$dir"
    ln -sfn ../parquet-on/db-data "$dir/db-data"
done
"$runner" scan-queries-compacted-fixture-reference-forward.py vm parquet-on
"$runner" scan-queries-compacted-fixture-reference-reverse.py parquet-on vm
