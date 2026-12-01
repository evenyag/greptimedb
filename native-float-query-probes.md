# PromQL float rate and aligned instant selection

These optimized local replays use the production evaluators with synthetic, benchmark-shaped inputs. Each timing is the median of three trials with reversed run order in the middle trial. The candidate outputs match the controls bit-for-bit. The benchmark server replay predates these changes.

## Rate result assembly

Input contains 620 float samples at 30-second intervals. The rate evaluator computes 611 points over five-minute windows. The control already uses bulk ingestion of null-free segmented input. This trial adds batching of the evaluated output.

| Input | Segments | Bulk ingestion only (µs/series) | With batched output (µs/series) |
|---|---:|---:|---:|
| complete | 1 | 31.40 | 24.31 |
| complete | 6 | 31.27 | 24.46 |
| complete | 57 | 32.38 | 25.14 |
| nullable | 1 | 43.09 | 36.46 |
| nullable | 6 | 42.52 | 36.06 |
| nullable | 57 | 43.77 | 36.86 |
| stale | 1 | 34.88 | 27.80 |
| stale | 6 | 43.02 | 36.17 |
| stale | 57 | 44.09 | 36.92 |

[Batched output commit](https://github.com/evenyag/greptimedb/commit/126aa72)

## Aligned instant selection

The native driver runs an instant selector over each raw series, including native input admission and output delivery. The fast path requires an exact timestamp for every evaluation point in one single-field float chunk. Offset and regularity are checked. The path copies the selected values into one owned result buffer.

| Input | Segments | Control (µs/series) | Aligned selection (µs/series) |
|---|---:|---:|---:|
| aligned | 1 | 49.64 | 7.32 |
| aligned | 6 | 49.54 | 7.23 |
| aligned | 57 | 52.60 | 8.82 |
| jitter | 1 | 47.88 | 47.47 |
| jitter | 6 | 51.18 | 53.54 |
| jitter | 57 | 52.28 | 51.90 |
| nullable | 1 | 50.01 | 49.63 |
| nullable | 6 | 51.23 | 50.20 |
| nullable | 57 | 52.44 | 51.95 |
| stale | 1 | 49.08 | 48.57 |
| stale | 6 | 50.19 | 50.36 |
| stale | 57 | 51.11 | 51.19 |

On the indexed benchmark DB, `timestamp(kube_pod_info{host_network="false"})` returned 6,256,640 values for 10,240 series. Every value equaled its evaluation timestamp, and every series had all 611 positions. This checks the timestamp shape of Q09's right-hand metric before its join-side restriction. It does not measure how often the runtime receives one raw chunk in the complete Q09 plan.

The optimized unit-test binary passed 1,414 tests with one ignored. The run skipped the histogram NaN sign assertion that reproduced on the same earlier control.

[Aligned selection commit](https://github.com/evenyag/greptimedb/commit/e83db0a)
