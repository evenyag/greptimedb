#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
sudo -n docker inspect --format '{{json .Config.Cmd}}' o11ybench-v6-comparison-vm |
 jq -e 'index("-search.disableCache") != null' >/dev/null
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
"$runner" scan-queries-vm-all-query-cost.py vm --cpu 4
"$runner" vm-all-query-profile.py
