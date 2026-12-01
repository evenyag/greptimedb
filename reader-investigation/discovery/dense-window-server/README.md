# Server replay with ordered dense offsets and float-only range evaluation

The candidate nightly at `4547b2a` adds ordered dense read-ahead offsets and a complete single-float range-evaluation path. The baseline at `9c171c1` and candidate use the same retained SSTs, mixed layout, constant sequences, and decoded series-index cache settings. Narthex uses no query, selector, or range-result cache. Exact labels, timestamps, and values matched across all 12 queries before timing.

## Latency and CPU

Traffic alternated arm order. Each warm mean uses 20 samples. The combined warm geometric mean fell **3.5%** and the first-request geometric mean fell **3.2%**. First requests use freshly started processes with the filesystem cache retained. Against historical results on the same workload, the candidate measured **2.65× VictoriaMetrics** and **0.71× cache-on Parquet**. The Parquet ratio includes a large Q09 outlier.

Q05 warm latency fell from 225.21 to 197.63 ms, Q10 from 156.49 to 140.67 ms, and Q11 from 213.11 to 191.82 ms. On Q11, total warm CPU fell from 689.90 to 609.86 CPU ms per request. Sample attribution estimated range-evaluation CPU fell from 251.85 to 156.22 ms. The CPU breakdown scales exclusive flamegraph samples using an independent cgroup run and should be read as an estimate.

[All queries, p50, p95, and storage stages](summary.md) · [CPU profile comparison](cpu-profile-summary.md). The adjacent-range cache coalescing candidate is separate and has retained-SST scan evidence.
