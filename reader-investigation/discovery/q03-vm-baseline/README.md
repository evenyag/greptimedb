# VictoriaMetrics Q03 CPU baseline

The existing o11ybench VictoriaMetrics instance ran Q03 against the fixed-prefix Kubernetes fixture with the result cache disabled. The CPU profile sampled 201 successful warm requests over 12 seconds. A separate cgroup measurement after three warm-ups averaged 175.44 CPU milliseconds and 61.38 wall milliseconds across 20 requests.

| Profile category | Sampled CPU share | Estimated CPU ms per request |
|---|---:|---:|
| Rollup and aggregation | 34.0% | 59.7 |
| Sample decoding | 26.5% | 46.5 |
| Other storage | 17.5% | 30.7 |
| Other PromQL | 12.3% | 21.6 |
| Runtime allocation and scheduling | 7.2% | 12.6 |
| Storage index search and unattributed | 2.5% | 4.4 |

The estimates multiply the separate cgroup CPU measurement by the exclusive profile shares. Parallel work makes CPU time per request higher than wall time. The benchmark comparison continues to use the unprofiled latency samples.
