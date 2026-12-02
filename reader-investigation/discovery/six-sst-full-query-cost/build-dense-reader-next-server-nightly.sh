#!/usr/bin/env bash
set -euo pipefail
read -r sha tree <dense-reader-next-server-build.pin
test "${#sha}" = 40 && test "${#tree}" = 40
remote=ecs-user@172.20.48.54
opts=(-o BatchMode=yes -o ConnectTimeout=8 -o ServerAliveInterval=30 -i "$HOME/.ssh/other_ecs_ed25519")
ssh "${opts[@]}" "$remote" "bash -s -- $sha $tree" >dense-reader-next-server-build.log 2>&1 <<'REMOTE'
set -euo pipefail
cd "$HOME/narthex-e6784fbfb-build/source"
test -z "$(git status --porcelain)"
export PATH="$HOME/.cargo/bin:$PATH"
if [[ -d ../cargo-cache/git ]]; then export CARGO_HOME="$(realpath ../cargo-cache)"; fi
git fetch https://github.com/evenyag/greptimedb.git refs/heads/poc/narthex-dense-read-counters
git switch --detach "$1"
test "$(git rev-parse 'HEAD^{tree}')" = "$2"
cargo build --locked --jobs 3 --bin greptime --profile nightly --features servers/dashboard,mito2/test
REMOTE
path=narthex-e6784fbfb-build/source/target/nightly/greptime
scp "${opts[@]}" "$remote:$path" greptime-dense-reader-next-server.incoming
digest=$(ssh "${opts[@]}" "$remote" "sha256sum $path" | cut -d ' ' -f 1)
printf '%s  greptime-dense-reader-next-server.incoming\n' "$digest" | sha256sum -c -
chmod +x greptime-dense-reader-next-server.incoming
mv greptime-dense-reader-next-server.incoming greptime-dense-reader-next-server
./greptime-dense-reader-next-server --version
