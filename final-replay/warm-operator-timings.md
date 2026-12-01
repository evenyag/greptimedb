# Warm TQL ANALYZE

Each query ran after three warmups. Operator self time may accumulate across partitions.

| Query | Operator | Input batches | Input samples | Self time |
|---|---|---:|---:|---:|
| Q06 | Aggregate: sum by [pod] final | 4 | 2444 | 239us |
| Q06 | Aggregate: sum by [pod] partial | 32 | 19552 | 356us |
| Q06 | Binary: * ignoring [] one-to-one | 32 | 19552 | 91us |
| Q06 | Window: irate [300000ms] offset 0 anchor - on grid 1742550600000/30000x611 | 32 | 19840 | 2.7ms |
| Q09 | Aggregate: sum by [pod] complete | 256 | 156416 | 1.5ms |
| Q09 | Binary: * on [cluster, namespace, pod] many-to-one [] | 552 | 161304 | 18ms |
| Q09 | Vector: topk 1 by [cluster, namespace, pod] | 8 | 4888 | 265us |
| Q09 | Aggregate: max by [cluster, namespace, pod] complete | 512 | 312832 | 2.6ms |
| Q09 | Binary: * ignoring [] one-to-one | 544 | 156416 | 991us |
| Q09 | Window: rate [300000ms] offset 0 anchor - on grid 1742550600000/30000x611 | 552 | 158720 | 15ms |
| Q09 | Instant: lookback 300000ms offset 0 on grid 1742550600000/30000x611 | 1094 | 317440 | 40ms |
| Q10 | Vector: histogram_quantile 0.99 | 24 | 14664 | 380us |
| Q10 | Aggregate: sum by [instance, le] final | 96 | 58656 | 6.5ms |
| Q10 | Aggregate: sum by [instance, le] partial | 3840 | 2346240 | 36ms |
| Q10 | Window: rate [300000ms] offset 0 anchor - on grid 1742550600000/30000x611 | 3840 | 2380800 | 228ms |
| Q11 | Aggregate: sum by [] final | 4 | 2444 | 375us |
| Q11 | Aggregate: sum by [] partial | 5120 | 3128320 | 43ms |
| Q11 | Window: rate [300000ms] offset 0 anchor - on grid 1742550600000/30000x611 | 5120 | 3174400 | 402ms |
