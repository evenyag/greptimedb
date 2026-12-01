#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
while tmux has-session -t =narthex-dense-float-probe 2>/dev/null; do sleep 2; done
exec 9>../../benchmark-vm.lock
flock 9
for fixture in q05-all-dense-value-frames.bin table-1037-value-frames.bin table-1040-value-frames.bin; do
    printf '%s\n' "$fixture"
    for repeat in 1 2 3; do ./dense-float-production-probe "$fixture"; done
done
