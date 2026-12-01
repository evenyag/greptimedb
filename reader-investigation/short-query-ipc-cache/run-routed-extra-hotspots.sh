#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
ref=merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate
"$p" scan-queries-raw-routed.py "$ref-profile" --only 6 10 --cold-stages 810 --stage-warmups 3
"$p" scan-queries-raw-routed.py "$ref" --only 6 10 --cpu 1
"$p" scan-queries-raw-routed.py "$ref" --only 6 10 --profile 6 10
