# Warm CPU comparison with VictoriaMetrics

CPU estimates apply each flamegraph's exclusive sample share to total CPU per request measured in a separate trial. CPU spans workers. Categories follow the available symbols in each engine.

| Query | Narthex total CPU ms | VictoriaMetrics total CPU ms | Narthex sample scan/decode + merge/dedup | VictoriaMetrics index search + sample decoding + other storage | Narthex range evaluation | VictoriaMetrics rollup + aggregation |
|---|---:|---:|---:|---:|---:|---:|
| Q03 | 288.77 | 166.81 | 176.24 | 73.73 | 0.00 | 56.72 |
| Q11 | 587.93 | 265.42 | 253.69 | 118.91 | 158.05 | 104.04 |

The VictoriaMetrics storage figure includes 44.21 ms of sampled decoding for Q03 and 54.94 ms for Q11. The VictoriaMetrics rollup bucket also includes aggregations, and the Narthex range-evaluation bucket covers its window functions. Treat operator-level cross-engine attribution as directional. Wall latency is measured separately.

The Q03 and Q11 Narthex profiles and CPU measurements are beside this report. VictoriaMetrics CPU totals and measurement configuration are in [the refreshed VictoriaMetrics reference](https://github.com/evenyag/greptimedb/tree/c42e0bb/reader-investigation/discovery/victoriametrics-refreshed).
