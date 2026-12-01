## q03.pb.gz

Total attributed CPU time is 34.05 s.

| Stack category | CPU share |
|---|---:|
| Rollup and aggregation | 34.0% |
| Sample decoding | 26.5% |
| Other storage | 17.5% |
| Other PromQL | 12.3% |
| Runtime allocation and scheduling | 7.2% |
| Other | 2.3% |
| Storage index search | 0.2% |

| Top leaf function | CPU share |
|---|---:|
| `github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/promql.(*rollupConfig).doInternal` | 20.5% |
| `github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding.unmarshalVarInt64sSlow` | 15.1% |
| `github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/promql.seekFirstTimestampIdxAfter` | 10.9% |
| `github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/promql.updateAggrMax` | 4.4% |
| `runtime.memmove` | 4.0% |
| `github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal.AppendDecimalToFloat` | 3.2% |
| `github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/promql.rollupDefault` | 2.7% |
| `runtime.tryDeferToSpanScan` | 2.6% |
| `runtime.findObject` | 1.5% |
| `github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding.unmarshalInt64NearestDelta` | 1.4% |

## q11.pb.gz

Total attributed CPU time is 35.22 s.

| Stack category | CPU share |
|---|---:|
| Rollup and aggregation | 39.2% |
| Other storage | 23.8% |
| Sample decoding | 20.7% |
| Other PromQL | 14.4% |
| Runtime allocation and scheduling | 1.4% |
| Storage index search | 0.3% |
| Other | 0.2% |

| Top leaf function | CPU share |
|---|---:|
| `github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/promql.(*rollupConfig).doInternal` | 20.7% |
| `github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/promql.rollupDerivFast` | 15.0% |
| `github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/promql.seekFirstTimestampIdxAfter` | 8.2% |
| `github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding.unmarshalVarInt64sSlow` | 4.3% |
| `github.com/VictoriaMetrics/VictoriaMetrics/app/vmselect/promql.removeCounterResets` | 3.8% |
| `runtime.memmove` | 3.8% |
| `github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal.AppendDecimalToFloat` | 3.4% |
| `runtime.cgocall` | 2.8% |
| `github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding.unmarshalInt64NearestDelta2` | 2.8% |
| `github.com/VictoriaMetrics/VictoriaMetrics/lib/storage.(*TSID).Less` | 2.6% |

