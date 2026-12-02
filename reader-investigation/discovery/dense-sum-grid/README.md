# Compensated sum on contiguous float grids

After the steady-rate change, the generic FloatState::update accounted for
6.72% of sampled Q10 CPU and 5.80% of Q11 CPU. The dense sum candidate
at 5d60b47 selects a fixed-width state loop for null-free, single-field
grid spans. It uses the original Neumaier update and preserves sample
order, block admission, and sparse or histogram fallback.

| Samples | Grid block offset | Generic | Dense sum |
|---:|---:|---:|---:|
| 256 | 0 | 3.601 ns/sample | 1.573 ns/sample |
| 222 | 17 | 3.631 ns/sample | 1.586 ns/sample |
| 99 | 0 | 3.683 ns/sample | 1.592 ns/sample |

Medians of 11 alternating optimized trials with synthetic values.
The generic control receives its operator at runtime, as in the execution
path. The measured code excludes grouping, reservation, and scan work.
The optimized extracted regression passed for first samples, compensation,
signed zero, overflow, and NaN propagation. Server activation and latency
still need validation.

## Nightly replay

Nightly 5d60b47 preserved the exact result digests on all 12 queries.
The query parallelism was four and the file fixture, durations and cache
settings were identical between the Narthex arms. Both orders ran ten
warm requests and one fresh-process first request per query. The filesystem
cache stayed in place.

Q05, Q10 and Q11 improved 3.3%, 4.2% and 2.4% warm, in the same direction
in both orders. Q03 and Q07 were 2.9% and 4.6% slower. The warm geometric mean
over all 12 moved from 1.000 to 0.997 relative to the steady-rate control.
Estimated native aggregation CPU on Q10 fell from 37.50 to 19.64 ms
and Q11 fell from 45.90 to 21.39 ms per request. The named generic float
state update disappeared from both profiles.

The full tables, CPU attribution and refreshed Parquet and VictoriaMetrics
comparisons are in the adjacent summary files.
