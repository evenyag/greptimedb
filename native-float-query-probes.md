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

## Aligned instant selection across raw chunks

The final server's Q09 TQL profile delivered 1,094 raw batches for 512 right-hand series. The single-chunk optimization alone cannot cover this shape. The follow-up reads an aligned grid across ordered fragments while still checking timestamp ordering outside the selected span.

| Input | Raw chunks | Single-chunk optimization (µs/series) | Ordered-fragment optimization (µs/series) |
|---|---:|---:|---:|
| aligned | 1 | 6.60 | 7.33 |
| aligned | 2 | 49.84 | 7.66 |
| aligned | 3 | 50.75 | 8.18 |
| aligned | 6 | 52.79 | 9.78 |
| jitter | 1 | 49.41 | 51.57 |
| jitter | 2 | 49.88 | 52.51 |
| jitter | 3 | 50.62 | 52.79 |
| jitter | 6 | 52.93 | 55.13 |
| nullable | 1 | 51.09 | 53.41 |
| nullable | 2 | 49.94 | 52.80 |
| nullable | 3 | 50.97 | 53.30 |
| nullable | 6 | 52.96 | 55.50 |
| stale | 1 | 49.67 | 51.92 |
| stale | 2 | 50.03 | 53.02 |
| stale | 3 | 50.38 | 53.08 |
| stale | 6 | 53.29 | 55.90 |

The synthetic driver again checks exact output positions and value bits. Some nonmatching inputs cost more when the runtime checks the aligned path and then falls back. The full optimized unit-test run passed 1,414 tests with the same known histogram assertion skipped and one ignored.

[Ordered-fragment commit](https://github.com/evenyag/greptimedb/commit/c1464d4)

## Reuse of rate-window extrapolation geometry

The evaluator reuses the calculated time-based factor while neighboring windows have the
same sample span, boundary gaps, and point count. It still accounts for counter resets and
the zero-point rule on each window. Three successive geometry misses turn reuse off for the
rest of the batch. In the initial experiment without this backoff, jitter input regressed
15–17% on the full evaluator.

| Input | Float segments | Previous evaluator (µs/series) | Geometry reuse with backoff (µs/series) |
|---|---:|---:|---:|
| complete | 1 | 24.73 | 22.91 |
| complete | 6 | 26.21 | 24.17 |
| complete | 57 | 27.55 | 25.28 |
| jitter | 1 | 25.29 | 25.95 |
| jitter | 6 | 27.20 | 27.57 |
| jitter | 57 | 26.76 | 27.46 |
| nullable | 1 | 35.83 | 34.33 |
| nullable | 6 | 38.51 | 36.65 |
| nullable | 57 | 37.22 | 35.45 |
| stale | 1 | 26.73 | 25.00 |
| stale | 6 | 37.86 | 35.29 |
| stale | 57 | 37.09 | 35.64 |

All probe outputs match exactly. The optimized unit-test run passed 1,414 tests, with one
ignored and the histogram NaN sign assertion excluded. Query-level improvement for these
PromQL experiments is pending a new nightly server build and the identical replay.

[Rate geometry reuse commit](https://github.com/evenyag/greptimedb/commit/56dd1eb)
