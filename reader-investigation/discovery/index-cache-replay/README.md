# Decoded series-index cache and prefetch replay

One optimized nightly binary at `9c171c1` ran every Narthex arm. All arms used the same mixed-layout, constant-sequence SSTs and existing bulk discovery and whole-batch dedup flags. The combined arm caches decoded series-index columns and blocks and prefetches the first batch of the next index. Query, selector, and range result caching were disabled for Narthex.

- Across 12 queries, the combined arm reduced the warm geometric mean by **7.8%**, with 20 measured warm requests per query across opposite arm orders. The first-request geometric mean improved **0.6%**. First requests used fresh processes with the filesystem cache retained.
- The latency ratios against historical references on the same query inputs were **2.72× VictoriaMetrics** and **0.73× Parquet with range cache enabled**. The Parquet ratio includes the Q09 outlier. Narthex was faster on seven queries and slower on five.
- Warm series discovery dropped from **4.05 to 0.69 ms** on Q06 and **6.76 to 0.76 ms** on Q07. The cache-only arm captured most of the latency gain on these two queries. The combined flag adds bounded prefetch and showed little overall first-request gain.
- The 12 responses matched the prior exact Narthex reference for every checked arm. Four concurrent Q07 requests matched labels, timestamps, and values on each of two arms and two worker configurations. All 16 completed inside 103 ms.

[Full latency, stage, CPU, and memory tables](summary.md). Stage metrics accumulate across workers and may overlap. Warm memory snapshots measure process-wide anonymous memory after three warm-ups. In these small independent trials, the combined arm used 4.1 MiB more on Q06 and 1.1 MiB more on Q07.

The float-only range evaluation candidate was outside this nightly pin and awaits a paired server run.
