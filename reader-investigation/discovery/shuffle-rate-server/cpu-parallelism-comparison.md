# Warm CPU and effective parallelism

Both CPU figures use cgroup usage divided by 20 sequential requests. CPU
per elapsed wall is the average number of busy cores across that batch.
It includes the engine's non-query activity during the interval and provides
a utilization comparison on the benchmark host.

| Query | Narthex CPU ms/request | VM CPU ms/request | Narthex busy cores | VM busy cores | Narthex / VM CPU |
|---|---:|---:|---:|---:|---:|
| Q03 | 288.03 | 166.81 | 2.15 | 2.87 | 1.73× |
| Q10 | 419.10 | 199.63 | 3.10 | 3.07 | 2.10× |
| Q11 | 571.67 | 265.42 | 3.10 | 2.96 | 2.15× |

## Storage and framing

For the rewritten Narthex arm, warm CPU samples place sample scan plus merge
at 173.24 ms on Q03 and 263.01 ms on Q11. The earlier symbol-classified
VictoriaMetrics storage samples were about 73.73 and 118.91 ms respectively.
The engine boundaries differ, so these are directional comparisons.

Within the Narthex framing pipeline, the input packer and raw decoder account
for about 18.4 CPU ms on Q03 and 44.0 CPU ms on Q11. The broad framing and
repartition category is larger because it includes routing and other frame
stages. A typed scan handoff can remove the internal pack/decode pair on its
path. That scope covers only part of the total measured CPU gap.

