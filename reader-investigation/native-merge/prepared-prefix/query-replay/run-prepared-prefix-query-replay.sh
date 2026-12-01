#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec 9>../../benchmark-vm.lock
flock 9
read -r sha <prepared-prefix-query.pin
./greptime-prepared-prefix-merge --version | grep -Fxq "commit: $sha"
bench_python="$HOME/bench-runs/o11ybench/narthex-e6784fbfb-setup/venv/bin/python"
base=merge-disjoint-indexed-value-codecs-prefix
for mode in control candidate control-reverse candidate-reverse control-profile candidate-profile; do
    arm="$base-$mode"
    mkdir -p "$arm"
    if [[ ! -L "$arm/db-data" ]]; then
        ln -s ../value-codecs-full-fixture/db-data "$arm/db-data"
    fi
    test "$(realpath "$arm/db-data")" = "$(realpath value-codecs-full-fixture/db-data)"
    python3 - "$arm/toggles.json" "$mode" <<'PYCODE'
import json
from pathlib import Path
import sys
flags = json.loads(Path("merge-disjoint-indexed-value-codecs-candidate/toggles.json").read_text())
if sys.argv[2].startswith("candidate"):
    flags.append("prepared_prefix_merge")
if sys.argv[2].endswith("-profile"):
    flags.append("scan_substages")
Path(sys.argv[1]).write_text(json.dumps(flags))
PYCODE
done
"$bench_python" scan-queries.py "$base-control" "$base-candidate" --coverage
python3 verify-current-coverage.py merge-disjoint-indexed-value-codecs-full-candidate "$base-control" "$base-candidate"
for mode in control candidate; do
    cp "$base-$mode/coverage.json" "$base-$mode-reverse/"
done
"$bench_python" scan-queries.py "$base-control" "$base-candidate"
"$bench_python" scan-queries.py "$base-candidate-reverse" "$base-control-reverse"
python3 compare-final-replays.py "$base-control" "$base-candidate" >prepared-prefix-queries-paired.md
python3 compare-final-replays.py "$base-control-reverse" "$base-candidate-reverse" >prepared-prefix-queries-reverse.md
python3 scan-compare.py --labels vm parquet-on "$base-control" "$base-candidate" >prepared-prefix-all-engines.md

"$bench_python" scan-queries.py "$base-control-profile" "$base-candidate-profile" --only 5 11 --cold-stages 794 --stage-warmups 3
"$bench_python" scan-queries.py "$base-control" "$base-candidate" --profile 5 11
for q in 5 11; do
    python3 scan-stages.py "$q" "$base-control-profile" "$base-candidate-profile" --cold-trials 794 >"prepared-prefix-warm-stages-q$q.md"
    printf -v query_id '%02d' "$q"
    python3 summarize-scan-flamegraphs.py "$base-control/q$query_id.svg" "$base-candidate/q$query_id.svg" >"prepared-prefix-cpu-shares-q$query_id.md"
done
