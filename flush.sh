set -euo pipefail
bin=$1
out=$2
mkdir -p "$out"
export FLUSH_CASES=Both,BulkBoth FLUSH_RUNS=9
for sink in memory disk; do
 if [[ "$sink" == disk ]]; then export FLUSH_DISK=1; fi
 for kind in Both BulkBoth; do
   export FLUSH_CASES="$kind"
   SP_CASE=10000,1000,1000,10,disjoint,repeat "$bin" bench_narthex_flush --ignored --nocapture >"$out/$sink-$kind-sparse.flush" 2>&1
   if [[ -n ${FLUSH_FIXTURE:-} ]]; then "$bin" bench_narthex_flush --ignored --nocapture >"$out/$sink-$kind-replay.flush" 2>&1; fi
 done
done
