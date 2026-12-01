# Warm CPU profile for short queries

Verified nightly `4547b2a` on the retained mixed-layout fixture. The cgroup trial averaged 20 warm requests. CPU estimates apply exclusive profile shares to independent cgroup CPU measurements.

| Query | Wall ms | CPU ms | Planning CPU ms | Scheduler and blocking I/O CPU ms |
|---|---:|---:|---:|---:|
| Q06 | 10.64 | 17.44 | 2.70 | 3.89 |
| Q07 | 11.13 | 22.20 | 4.91 | 6.31 |

On Q07, DataFusion physical-plan creation accounted for 21.2% of all sampled CPU inclusively. The analyzer and the default physical planner each account for roughly 8% within that subtree. The native PromQL planner entry point accounts for about 1.3% of samples. Scheduler attribution can include inlined work.
