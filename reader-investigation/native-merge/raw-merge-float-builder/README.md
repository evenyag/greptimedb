# Build raw merge float arrays directly

A single optimized SST probe binary compares the existing intermediate
`Vec<Option<f64>>` with Arrow's primitive builder. Both arms scan the same
original sequence SSTs, share the exact key selection, use direct dense input
and raw output, and use one shared 512 MiB scan and merge pool. Both arms
disable offset map reuse. Each median uses ten timed single-worker runs.
Output digests match, including nulls and exact float bits.

| Metric table | Rows | Control median (ms) | Candidate median (ms) | Change |
|---|---:|---:|---:|---:|
| 1036 | 3,184,640 | 262.59 | 260.12 | -0.9% |
| 1126 | 6,359,040 | 515.25 | 509.75 | -1.1% |

The isolated benefit is about 1%. The builder also makes it possible to
copy whole contiguous null-free float runs in the next probe.
