# Residual warm CPU after regular-grid range evaluation

This replay used the verified 9327024 binary with the same configuration
as the 12-query timings. Flamegraph sample shares are scaled to an independent
20-request cgroup CPU measurement. Stages are mutually exclusive within that
attribution. Wall time and CPU time are in milliseconds per request.

| Query | Replay wall | Total CPU | Planning CPU | Sample reader CPU excluding named codec/cache | Framing and repartition CPU | Native frame pipeline CPU | Range-evaluation CPU |
|---|---:|---:|---:|---:|---:|---:|---:|
| Q07 | 10.54 | 20.28 | 4.79 | 3.74 | 3.36 | — | 0.84 |
| Q09 | 60.96 | 119.61 | 4.72 | 28.48 | 19.97 | 20.59 | 7.16 |
| Q10 | 118.44 | 369.05 | — | 71.75 | 56.61 | 11.65 | 96.90 |
| Q11 | 159.00 | 500.33 | — | 106.39 | 84.16 | 12.85 | 127.20 |

A dash means that group was outside the eight largest in the respective
profile. Q10's separately timed 118.44 ms is lower than the full replay's
132.40 ms, consistent with the warm outliers in one run order. Its range
evaluation still led at 96.9 CPU ms, followed by storage and repartition.
On Q09 the two framing and pipeline buckets together used 40.56 CPU ms.
A previous expression-only topk experiment left the coordinator join and
its reservation effectively unchanged. Evaluate the region output and local
exchange together before replacing framing, so that a change can reduce the
work done by the reader and downstream PromQL operators.
