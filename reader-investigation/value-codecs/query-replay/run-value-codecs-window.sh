#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-value-codecs
window=(--window-ms 1742555340000 1742559810000)
for mode in control candidate; do
  for suffix in window window-reverse; do
    arm="$base-$mode-$suffix"
    mkdir -p "$arm"
    ln -s "$(readlink "$base-$mode/db-data")" "$arm/db-data"
    cp "$base-$mode/toggles.json" "$arm/"
  done
done
"$p" scan-queries.py "$base-control-window" "$base-candidate-window" "${window[@]}" --coverage
python3 verify-current-coverage.py "$base-control-window" "$base-candidate-window"
"$p" scan-queries.py "$base-control-window" "$base-candidate-window" "${window[@]}" --only 5 11
"$p" scan-queries.py "$base-candidate-window-reverse" "$base-control-window-reverse" "${window[@]}" --only 5 11
