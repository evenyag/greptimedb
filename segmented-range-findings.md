# Segmented float range-window input

This experiment evaluates the production PromQL rate evaluator from source in two optimized local libraries. Input carries 620 samples at 30-second intervals and evaluates 611 points over five-minute windows. The probe checks exact value bits for each output. Each timing cell is the median of three 3,500-call trials with control and candidate order reversed in the middle trial.

| Input | Float segments | Control (µs/series) | Bulk ingest (µs/series) |
|---|---:|---:|---:|
| complete | 1 | 32.56 | 31.88 |
| complete | 6 | 43.02 | 31.66 |
| complete | 57 | 42.96 | 32.06 |
| nullable | 1 | 42.84 | 42.96 |
| nullable | 6 | 42.23 | 42.30 |
| nullable | 57 | 43.90 | 44.70 |
| stale | 1 | 34.73 | 34.58 |
| stale | 6 | 41.91 | 42.27 |
| stale | 57 | 43.24 | 43.52 |

The storage scan can supply disjoint fragments, and native series reconstruction retains their immutable Arrow segments. The rate evaluator can ingest null-free, unshifted single-field float segments without walking a generic sample iterator. It retains the predecessor across segment boundaries for counter resets.

All 87 range-evaluator tests passed. A histogram NaN sign-bit assertion failed in the broader suite and reproduced with the same bits on the control built against the same dependencies. This experiment uses synthetic inputs through the real rate evaluator. The all-engine server latency table uses the preceding build.

[Optimization commit](https://github.com/evenyag/greptimedb/commit/2b9fcd5)
