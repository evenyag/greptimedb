# Narthex bulk SST writes

**Goal** Bring combined series and sample write time close to frontend Parquet while keeping CPU and peak memory bounded. Use portable Rust without explicit SIMD.

- [x] Verify the three paired L0 inputs and pin [upstream 79f3ff7a](https://github.com/GreptimeTeam/greptimedb/commit/79f3ff7adfd62f47769527676e1e73e150e878f8).
- [x] Measure writer baselines and verify label sets in all three windows.
- [ ] Measure end-to-end frontend batching and writing.
- [ ] Compare peak RSS and additional live heap for each change.
- [ ] Profile the gap and test changes individually.
- [ ] Confirm on held-out windows, repeated series and disk.

## Writer results

Local numbers refer to unpublished changes in sequence. Only the tracker is published. The initial builds used different compilation settings. Matched rebuilds are in progress. The separate ID-only sample experiment is deferred.

Use the median of nine measured writes after two warmups. Record process CPU across all threads. Require at least 10% less combined write time per change and at most 3% CPU noise. Exclude input preparation, verification and profiling from timed trials. The real windows contain 960,000 series with one sample each.

| Revision | Change | Wall ms | CPU ms | Wall saved vs parent | CPU saved vs parent | Wall saved vs baseline | Wall / Parquet | Peak RSS MiB | Extra heap MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [79f3ff7a](https://github.com/GreptimeTeam/greptimedb/commit/79f3ff7adfd62f47769527676e1e73e150e878f8) | Initial Narthex, window A | 8,047 | 8,047 | — | — | — | 16.87× | 445 | 124.3 |
| Local 1 | One write per series block | 3,957 | 3,957 | 50.8% | 50.8% | 50.8% | 8.25× | 457 | 122.2 |
| Local 2 (provisional) | Account for active tags | 3,103 | 3,103 | 21.6% | 21.6% | 61.4% | 6.64× | 386 | 107.1 |
| Reference | Parquet, window A | 477 | 477 | — | — | — | 1.00× | 445 | 57.7 |

## Memory and workload checks

Report process peak RSS for each trial and additional live heap above the prepared input in a separate allocator run. Use fresh processes for comparisons. Investigate RSS growth above 5% and reject changes with a sustained increase above 5% in peak RSS or 10% in additional heap. Avoid allocating a row-by-schema matrix or keeping unbounded caches.

All three windows contain 4,459 metrics and 928 distinct label sets. Each metric has a fixed set of 12 labels across all its series. Use the supplied windows for that case, then check longer series, wider label sets and changes in label presence separately.

## Investigation

The initial pair CPU profile attributed 57.8% of samples to OpenDAL scanning queued buffer lengths, 15.9% to series compression and 12.7% to label processing. These are inclusive samples from a separate diagnostic run.

One scatter/gather write per block reduced OpenDAL queue-length scans from 57.8% to 0.7% of CPU samples, preserving both output sizes. Separate heap runs show 6.42M vs 6.47M allocation calls. Each check below is a median in ms.

| Writer check | Original | Local 1 |
|---|---:|---:|
| Held-out window B | 8,156 | 4,030 |
| Held-out window C | 8,179 | 3,998 |
| Window A on local disk | 8,307 | 4,118 |
| 16 points per series, 8 tags | 355 | 324 |
| 3 points per series, 36 tags | 1,544 | 1,073 |
