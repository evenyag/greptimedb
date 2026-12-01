# CPU profile comparison

| Query | VM warm mean (ms) | Narthex warm mean (ms) | VM rollup and aggregation | VM sample decoding | Narthex range and aggregation | Narthex merge and dedup |
|---|---:|---:|---:|---:|---:|---:|
| Q05 | 138.60 | 647.10 | 36.6% | 13.2% | 32.4% | 13.0% |
| Q06 | 2.23 | 18.62 | 22.9% | 11.1% | 13.0% | 6.0% |
| Q09 | 18.46 | 146.32 | 34.0% | 14.1% | 10.0% | 12.2% |
| Q10 | 63.67 | 366.29 | 39.2% | 20.4% | 34.8% | 14.3% |
| Q11 | 86.19 | 618.73 | 39.2% | 20.7% | 32.8% | 14.5% |

Latency is from the matched ten-request warm replay. Profile percentages are shares of each engine's own samples.
VictoriaMetrics profiles used twelve-second Go CPU captures with its query cache disabled. Narthex used fifteen-second pprof-rs captures at 99 Hz on the fully indexed database with buffered merge runs.

VictoriaMetrics query traces showed rate and incremental sum aggregation in one rollup stage for Q10 and Q11. The stage processed 3,840 and 5,120 series respectively. GreptimeDB's native range evaluation and aggregation execute as separate operators. Narthex still spends 13–15% of sampled CPU in merge and dedup on those broad queries.

## GreptimeDB operator timings

These are self-compute times from one TQL ANALYZE of each query on the indexed buffered build. They accumulate across physical partitions and can exceed HTTP latency.

| Query | Range window | Instant selector | Main aggregation | Matching |
|---|---:|---:|---:|---:|
| Q06 | 2.7 ms | — | 1.0 ms | — |
| Q09 | 15 ms | 34 ms | 7.2 ms max and 4.7 ms sum | 21 ms |
| Q10 | 257 ms | — | 146 ms partial sum | — |
| Q11 | 446 ms | — | 185 ms partial sum | — |

The final histogram quantile for Q10 took 0.41 ms. The largest measured upper-layer costs for Q10 and Q11 are rate evaluation and partial sum. Q09 also spends substantial time on instant selection and vector matching.
