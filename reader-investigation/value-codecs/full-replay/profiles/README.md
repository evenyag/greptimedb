# Fully recoded dense SST CPU profiles

Both GreptimeDB arms used the same optimized binary, query settings and dataset. The candidate had all six dense SSTs recoded. Each CPU measurement used 20 sequential warm requests. Effective cores are server cgroup CPU time divided by wall time. VictoriaMetrics results came from a separate warm capture of the same queries on the same host with its query result cache disabled.

| Query | Arm | Mean request (ms) | Server CPU per request (ms) | Effective cores |
|---|---|---:|---:|---:|
| Q05 | Original codecs | 419.89 | 1431.03 | 3.41 |
| Q05 | Adaptive codecs | 352.51 | 1176.72 | 3.33 |
| Q05 | VictoriaMetrics | 149.04 | 380.15 | 2.54 |
| Q11 | Original codecs | 414.70 | 1407.73 | 3.39 |
| Q11 | Adaptive codecs | 344.61 | 1150.28 | 3.34 |
| Q11 | VictoriaMetrics | 88.13 | 261.32 | 2.96 |

Recoding saved 18% of server CPU on both queries. Adaptive Narthex still used 3.10× and 4.40× the VictoriaMetrics server CPU on Q05 and Q11. The candidate profiles attribute 12.8–13.7% of samples to Mito merge and dedup, 20.6–21.4% to PromQL range evaluation, and 4.6% to native aggregation. Prefix merge targets the storage cost and a separate query execution investigation should time range evaluation and aggregation on the same replay.
