# Batch the final windows of a single-float series

The optimized evaluator accumulates final grid windows for a single float
field when no histogram or range modifier is present. It reuses the same
batch kernels and streaming evaluator. [Candidate source](https://github.com/evenyag/greptimedb/commit/dc8e43e)

On synthetic 620-sample range inputs, a complete one-segment series took
22.50 µs in the control and 17.43 µs in the candidate. Tests covered jitter,
nulls, and stale samples, with output bits checked in every configuration.
All 87 focused range-evaluator tests passed in the optimized test binary.

The real-input probe first reads the existing constant-sequence SST
fixture using the production Mito reader and bulk merge. The timer covers
only evaluation, after the raw chunks are loaded. It compares 5-minute
rate over 611 grid positions with 30-second steps. Each arm has ten timed
trials ordered in alternating blocks. Digests include every output
position, exact floating-point bits, and series completion.

| Metric table | Raw chunks | Evaluated points | Control (ms) | Candidate (ms) | Change |
|---|---:|---:|---:|---:|---:|
| 1036 | 5,120 | 3,128,320 | 109.36 | 82.50 | −24.6% |
| 1126 | 10,240 | 6,256,640 | 223.28 | 163.42 | −26.8% |

The real-input timings are single-worker evaluator measurements. Storage,
planning, aggregation and HTTP are outside the timer. The server cache
build was pinned before this separate evaluator change.
