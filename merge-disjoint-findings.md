# Guarded whole-batch passthrough

Same nightly binary, same indexed mixed-layout database, selector and range-result caches disabled. Buffered merge runs were disabled for both arms. Both arms matched the indexed reference on labels, timestamps, and value digests for all 12 queries. The table compares HTTP warm mean (2 warmups, 10 timed requests) and per-request stage means from three separate replays after 3 warmups each. Stage times accumulate over scan tasks and can overlap.

| Query | HTTP warm mean (ms) | Merge incl. fetch (ms) | Merge fetch (ms) | Dedup (ms) | Row fetch calls | Batch fetch calls |
|---|---:|---:|---:|---:|---:|---:|
| Q05 | 749.31 → 768.35 | 1381.90 → 976.96 | 806.66 → 857.07 | 148.13 → 35.28 | 2581064 → 5120 | 5165 → 30720 |
| Q10 | 442.24 → 530.71 | 953.06 → 689.65 | 482.49 → 595.22 | 79.79 → 25.36 | 2374456 → 3840 | 95 → 23040 |
| Q11 | 715.68 → 747.21 | 1332.44 → 923.09 | 777.56 → 811.50 | 142.25 → 36.90 | 2579552 → 5120 | 5180 → 30720 |

Batch passthrough cuts merge and dedup work, increases batch fetch frequency, and regresses end-to-end latency in all three measured queries. Decoded rows are unchanged. Keep the flag experimental and compare the final candidate with buffered merge runs enabled in both arms.

A separate warm TQL ANALYZE comparison found identical SeriesScan output counts, raw PromQL input batches, and input samples on each query. This rules out increased batch counts at the PromQL boundary for these runs. The measured extra calls are inside Mito's merge stage. The single SQL ANALYZE wall-clock sample did not reproduce the larger Q10 HTTP gap, so it does not isolate the full cause.

| Query | SeriesScan output counter, both arms | Raw PromQL batches, both arms | SeriesScan conversion (ms) | TQL ANALYZE elapsed (ms) |
|---|---:|---:|---:|---:|
| Q05 | 10,285 | 5,120 | 18 → 20 | 739 → 753 |
| Q10 | 4,221 | 3,840 | 6.8 → 7.1 | 439 → 444 |
| Q11 | 10,300 | 5,120 | 22 → 18 | 745 → 711 |

Two 15-second warm HTTP CPU profiles on Q10 each completed 33 requests and captured 4,186 versus 4,182 samples. Server-reported mean PromQL latency in these profile windows was 464.3 versus 458.4 ms. The stage regressions in earlier trials therefore varied by run. The [Q10 profile comparison](merge-disjoint-q10-cpu-shares.md) shows comparable CPU shares for merge/dedup (26.0% versus 26.9%) and range evaluation (19.9% versus 18.8%).
