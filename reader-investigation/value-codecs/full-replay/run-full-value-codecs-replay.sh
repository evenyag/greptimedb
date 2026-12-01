#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
until [[ -s full-value-codecs-stage.exit ]]; do sleep 5; done
test "$(cat full-value-codecs-stage.exit)" = 0
exec 9>../../benchmark-vm.lock
flock 9
read -r sha tree <dense-value-codecs-build.pin
./greptime-dense-value-codecs --version | grep -Fxq "commit: $sha"
p="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-value-codecs-full
for mode in control candidate control-reverse candidate-reverse control-profile candidate-profile; do
    arm="$base-$mode"
    mkdir -p "$arm"
    fixture=mixed-index-coverage
    if [[ "$mode" == candidate* ]]; then fixture=value-codecs-full-fixture; fi
    if [[ ! -L "$arm/db-data" ]]; then ln -s "../$fixture/db-data" "$arm/db-data"; fi
    test "$(realpath "$arm/db-data")" = "$(realpath "$fixture/db-data")"
    python3 - "$arm/toggles.json" "$mode" <<'PY'
import json
from pathlib import Path
import sys
flags=json.loads(Path("merge-disjoint-indexed-value-codecs-control/toggles.json").read_text())
if sys.argv[2].endswith("-profile"):
    flags.append("scan_substages")
Path(sys.argv[1]).write_text(json.dumps(flags))
PY
done
"$p" scan-queries.py "$base-control" "$base-candidate" --coverage
python3 verify-current-coverage.py merge-disjoint-indexed-value-codecs-control "$base-control" "$base-candidate"
for mode in control candidate; do cp "$base-$mode/coverage.json" "$base-$mode-reverse/"; done
"$p" scan-queries.py "$base-control" "$base-candidate"
"$p" scan-queries.py "$base-candidate-reverse" "$base-control-reverse"
python3 compare-final-replays.py "$base-control" "$base-candidate" >full-value-codecs-forward.md
python3 compare-final-replays.py "$base-control-reverse" "$base-candidate-reverse" >full-value-codecs-reverse.md
python3 summarize-full-value-codecs-replay.py >full-value-codecs-warm-summary.md
"$p" scan-queries.py "$base-control-profile" "$base-candidate-profile" --only 5 11 --cold-stages 795 --stage-warmups 3
for q in 5 11; do
    python3 scan-stages.py "$q" "$base-control-profile" "$base-candidate-profile" --cold-trials 795 >"full-value-codecs-warm-stages-q$q.md"
done
