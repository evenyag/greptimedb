set -euo pipefail
bin=$1
function compare_case() {
    local name=$1 spec=$2
    echo "$(date +%T) $mode $name"
    SP_CASE=$spec SP_RUNS=9 "$bin" bench_sparse_writer --ignored --nocapture >"$mode/$name.time" 2>&1
    SP_CASE=$spec SP_STATS=1 "$bin" bench_sparse_writer --ignored --nocapture >"$mode/$name.stats" 2>&1
}
for mode in full upper drop scan count lean compact simple physical unshared;do
    unset SP_UPPER SP_DROP SP_SCAN SP_COUNT SP_PHYSICAL SP_UNSHARED
    case $mode in
        upper) export SP_UPPER=1;;
        drop) export SP_DROP=1;;
        scan) export SP_SCAN=1;;
        count) export SP_COUNT=1;;
        lean) export SP_UPPER=1 SP_DROP=1;;
        compact) export SP_UPPER=1 SP_SCAN=1;;
        simple) export SP_UPPER=1 SP_DROP=1 SP_SCAN=1;;
        physical) export SP_PHYSICAL=1;;
        unshared) export SP_UNSHARED=1;;
    esac
    mkdir -p "$mode"
    if [[ $mode == full || $mode == unshared ]];then
        SP_RUNS=9 SP_CASE=10000,1,4096,10,same,repeat SP_READ=1 "$bin" bench_sparse_writer --ignored --nocapture >"$mode/read10000.time" 2>&1
    fi
    if [[ $mode == unshared ]];then continue;fi
    compare_case dense 100,1,10000,100,same,repeat
    compare_case width10000 10000,1,100000,10,same,repeat
    compare_case short 10000,1000,64,10,disjoint,repeat
    compare_case tiny 50000,1000,10,10,disjoint,repeat
    compare_case long 10000,1,25000,10,same,long
    compare_case unique 10000,1,25000,10,same,unique
    compare_case disjoint 10000,1000,1000,10,disjoint,repeat
done
