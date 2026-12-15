set -euo pipefail
bin=$1
function compare_case(){
 local variant=$1 name=$2 spec=$3
 echo "$(date +%T) $variant $name"
 mkdir -p "$variant"
 SP_CASE="$spec" SP_RUNS=9 "$bin" bench_sparse_writer --ignored --nocapture >"$variant/$name.time" 2>&1
 SP_CASE="$spec" SP_STATS=1 "$bin" bench_sparse_writer --ignored --nocapture >"$variant/$name.stats" 2>&1
}
for mode in active pool sizing;do
 export SP_MODE=$mode
 compare_case "$mode" width10000 10000,1,100000,10,same,repeat
 compare_case "$mode" warmdrop 1000,100,256,100,warmdrop,alternating
 compare_case "$mode" rotate 10000,1,4000,10,rotate,repeat
 compare_case "$mode" disjoint 10000,1000,1000,10,disjoint,repeat
done
unset SP_MODE
for n in 0 288;do
 export SP_CACHE="$n"
 compare_case "cache$n" width10000 10000,1,100000,10,same,repeat
 compare_case "cache$n" constant 10000,1,100000,10,same,constant
 compare_case "cache$n" unique 10000,1,100000,10,same,unique
 compare_case "cache$n" promotion-100-256 1000,100,256,100,same,alternating
 compare_case "cache$n" warmdrop 1000,100,256,100,warmdrop,alternating
done
unset SP_CACHE
mkdir -p shared
for w in 1000 10000; do
 SP_SHARE=1 SP_CASE="$w,1,4096,10,same,repeat" SP_READ=1 SP_RUNS=9 "$bin" bench_sparse_writer --ignored --nocapture >"shared/read$w.time" 2>&1
done
