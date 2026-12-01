# Guarded whole-batch passthrough

Same nightly binary, same indexed mixed-layout database, selector and range-result caches disabled. Buffered merge runs were disabled for both arms. Both arms matched the indexed reference on labels, timestamps, and value digests for all 12 queries. The table compares HTTP warm mean (2 warmups, 10 timed requests) and per-request stage means from three separate replays after 3 warmups each. Stage times accumulate over scan tasks and can overlap.

| Query | HTTP warm mean (ms) | Merge incl. fetch (ms) | Merge fetch (ms) | Dedup (ms) | Row fetch calls | Batch fetch calls |
|---|---:|---:|---:|---:|---:|---:|
| Q05 | 749.31 → 768.35 | 1381.90 → 976.96 | 806.66 → 857.07 | 148.13 → 35.28 | 2581064 → 5120 | 5165 → 30720 |
| Q10 | 442.24 → 530.71 | 953.06 → 689.65 | 482.49 → 595.22 | 79.79 → 25.36 | 2374456 → 3840 | 95 → 23040 |
| Q11 | 715.68 → 747.21 | 1332.44 → 923.09 | 777.56 → 811.50 | 142.25 → 36.90 | 2579552 → 5120 | 5180 → 30720 |

Batch passthrough cuts merge and dedup work, increases batch fetch frequency, and regresses end-to-end latency in all three measured queries. Decoded rows are unchanged. Keep the flag experimental and compare the final candidate with buffered merge runs enabled in both arms.

The HTTP timing and stage trials finished before a later diagnostic replay left a process listening on the shared port. The later TQL and CPU profile comparisons were discarded because they reached that process. The harness now checks port availability and child liveness on startup and stops the systemd scope before reusing the endpoint.

## Verified diagnostic replay

Each diagnostic process independently bound the benchmark port. Warm TQL ANALYZE shows many more outputs at the SeriesScan boundary and the same raw input batch counts by the time data reaches PromQL.

| Query | SeriesScan outputs | Raw PromQL input batches, both arms | SeriesScan conversion (ms) | TQL ANALYZE elapsed (ms) |
|---|---:|---:|---:|---:|
| Q05 | 10,285 → 35,840 | 5,120 | 18 → 46 | 762 → 762 |
| Q10 | 4,221 → 26,880 | 3,840 | 7.3 → 32 | 448 → 532 |
| Q11 | 10,300 → 35,840 | 5,120 | 18 → 43 | 778 → 740 |

In a separate 15-second Q10 HTTP profile, control completed 32 requests at a server-reported mean of 469.5 ms. Passthrough completed 27 at 569.5 ms. Its share of sampled CPU shifted away from merge/dedup (27.7% → 7.5%) toward scheduling/blocking I/O, sparse-key conversion, and the native frame pipeline. The SeriesScan conversion and profile results support keeping larger buffered output batches. [Q10 CPU profiles by stage](merge-disjoint-q10-cpu-shares.md)
