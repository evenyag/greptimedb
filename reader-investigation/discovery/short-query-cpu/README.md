# Warm CPU profile for short queries

Verified nightly `4547b2a` on the retained mixed-layout fixture. The cgroup trial averaged 20 warm requests. CPU estimates apply exclusive profile shares to independent cgroup CPU measurements.

| Query | Wall ms | CPU ms | Planning CPU ms | Scheduler and blocking I/O CPU ms |
|---|---:|---:|---:|---:|
| Q06 | 10.64 | 17.44 | 2.70 | 3.89 |
| Q07 | 11.13 | 22.20 | 4.91 | 6.31 |

On Q07, DataFusion physical-plan creation accounted for 21.2% of all sampled CPU inclusively. The analyzer and the default physical planner each account for roughly 8% within that subtree. The native PromQL planner entry point accounts for about 1.3% of samples. Scheduler attribution can include inlined work.

The execution plans show one frontend plan and one region plan for Q06. Q07 has two region plans, one per binary operand, both on region 1024, plus the frontend plan. The warm profiling counters show 1,405 Q06 parses and 2,810 physical plan creations, and 1,379 Q07 parses and 4,137 physical plan creations. Physical plan creation averaged 1.27 ms per call for Q06 and 1.51 ms per call for Q07. Calls can overlap across regions or operands.
