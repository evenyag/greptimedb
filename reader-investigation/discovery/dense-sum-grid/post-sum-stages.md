# CPU costs after dense compensated sum

CPU ms per warm request, estimated from exclusive flamegraph samples scaled
to the independent cgroup CPU measurements. The last two columns are subsets
of sample reader CPU. Framing and routing includes native pipeline work and
thus includes work beyond encoding and decoding.

| Query | Total CPU | Sample reader | Range evaluation | Framing and routing | Merge and dedup | Aggregation | Sample stream loop | Block read |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q10 | 332.94 | 80.64 | 70.73 | 71.01 | 57.28 | 19.64 | 21.46 | 20.27 |
| Q11 | 451.75 | 109.37 | 97.04 | 102.00 | 74.32 | 21.39 | 29.25 | 25.14 |

Aggregation now accounts for less than 6% of either query's CPU. The reader,
repartitioning, and merge collectively account for about half. The named
sample stream and block-reader closures also contain inlined setup work.
An isolated change should be timed on retained SSTs before another server
build. The previous gap-accounting and prefetch-lookup probes each found
less than 1 ms per retained table pass, so they do not explain these buckets.
