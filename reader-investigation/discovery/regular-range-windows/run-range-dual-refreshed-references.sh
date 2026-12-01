#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while tmux has-session -t =narthex-range-dual-full 2>/dev/null; do sleep 5; done
test "$(cat range-dual-full-server.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
sudo -n docker inspect --format '{{json .Config.Cmd}}' o11ybench-v6-comparison-vm |
    jq -e 'index("-search.disableCache") != null' >/dev/null
for order in forward reverse; do
    dir="parquet-on-range-dual-reference-$order"
    mkdir -p "$dir"
    ln -sfn ../parquet-on/db-data "$dir/db-data"
done
"$runner" scan-queries-range-dual-reference-forward.py vm parquet-on
"$runner" scan-queries-range-dual-reference-reverse.py parquet-on vm
