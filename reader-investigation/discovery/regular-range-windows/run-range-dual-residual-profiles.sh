#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
runner="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
arm=merge-disjoint-indexed-discovery-dedup-fast-path-range-dual
"$runner" scan-queries-range-dual-server.py "$arm" --only 7 9 10 --cpu 4
"$runner" scan-queries-range-dual-server.py "$arm" --profile 7 9 10
"$runner" scan-queries-range-dual-server.py "$arm" --explain 7 9 10
