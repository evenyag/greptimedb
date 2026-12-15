set -euo pipefail
bin=$1
out=$2
mkdir -p "$out"
function run_case(){
  local name="$1" spec="$2"
  echo "$(date +%T) $name"
  SP_CASE="$spec" SP_RUNS=9 "$bin" bench_sparse_writer --ignored --nocapture >"$out/$name.time" 2>&1
  SP_CASE="$spec" SP_STATS=1 "$bin" bench_sparse_writer --ignored --nocapture >"$out/$name.stats" 2>&1
}
for w in 100 1000 10000 50000; do run_case width$w "$w,1,100000,10,same,repeat"; done
for v in constant unique; do run_case "$v" "10000,1,100000,10,same,$v"; done
run_case dense 100,1,10000,100,same,repeat
for n in 5 10 50 100; do
 for r in 63 64 65 256; do run_case promotion-$n-$r "1000,100,$r,$n,same,alternating"; done
done
for l in warmdrop warmreuse;do run_case "$l" "1000,100,256,100,$l,alternating"; done
run_case late 10000,1,100000,10,late,repeat
run_case rotate 10000,1,4000,10,rotate,repeat
for w in 1000 10000; do
 SP_CASE="$w,1,4096,10,same,repeat" SP_READ=1 SP_RUNS=9 "$bin" bench_sparse_writer --ignored --nocapture >"$out/read$w.time" 2>&1
done
for l in same half disjoint; do run_case "$l" "10000,1000,1000,10,$l,repeat"; done
