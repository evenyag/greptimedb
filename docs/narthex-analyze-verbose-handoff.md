# Narthex ANALYZE VERBOSE handoff

Start with per-query I/O attribution for series indexes and sample SSTs.
Then separate persisted and memtable discovery. Keep query behavior unchanged
until the measurements identify which optimization to try. This is a plan for
the code at `a2926abde7`. The observed run may predate shared cache support.

## What the slow run tells us

A five-minute PromQL range query with a 60s step and five-minute lookback
filtered a gauge by two label equalities and one anchored prefix regex, then
counted matching series by another label. The analyzed execution took 25.21s.
A separately reported 71.5s rule duration remains unexplained.

| Region (anonymized) | Index / sample files opened | Mem ranges | Discovery wall | Index blocks read / considered | Series payload MiB | Max partition mem scan | Unique series |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 45 / 43 | 109 | 14.58s | 12,350 / 13,036 | 1,135 | 469ms | 1 |
| B | 34 / 32 | 109 | 4.90s | 7,867 / 8,314 | 722 | 426ms | 2 |
| C | 26 / 30 | 115 | 22.46s | 8,252 / 8,627 | 758 | 366ms | 2 |
| D | 34 / 25 | 109 | 8.82s | 10,019 / 10,511 | 922 | 662ms | 5 |

Region C finished at 25.10s. Discovery consumed 89% of query wall time.
B and C fetched similar volumes, yet accumulated series fetch times were
14.74s and 114.65s. Concurrent fetches overlap. These durations cannot be
added to the wall time or used to infer object store latency.

Across regions, 95% of considered blocks were read. The reader examined
72.73M index rows and loaded 3.45 GiB of series payload for 10 unique series
and 155 samples. Local reads contribute to this byte count. The capture
cannot tell which cache tier supplied the bytes, which label dominated,
or how much discovery time went to memtables.

## 1. Attribute reads by source in verbose output

Extend [NarthexMetrics and columnar_metrics!](../src/mito2/src/read/scan_util.rs).
Keep the existing flat `counts`, `bytes` and `elapsed` maps, zero suppression,
partition aggregation and stream-local reporting. Use `SeriesReadMetrics`
and `SamplesReadMetrics` with distinct keys in the shared maps. Use
`series_` and `samples_` prefixes for new pairs. Preserve all existing keys.

| Question | Reuse | Gap to fill |
| --- | --- | --- |
| How much work reached the reader? | `series_blocks_considered`, `series_blocks_read`, `series_rows_examined`, `series_rows_output`, `series_column_reads`, `column_ranges` | Derive ratios outside the engine. Column reads and ranges are neither unique columns nor network requests. |
| How much did the payload path load? | `series_payload_fetched`, `fetched`, `requested`, `columnar_series_fetch_wall`, `columnar_payload_fetch_wall` | Keep existing totals. Source I/O can also include metadata, alignment and coalesced gaps. |
| Did the memory page cache help? | `common_cache::paged::PageFetchStats` and sample `payload_cache_hits` / `payload_cache_misses` | Propagate matching series page stats where available. Keep decoded-column and mask caches separate. |
| Did the local write cache help? | Parquet vocabulary `write_cache_hit`, `write_cache_fetch_elapsed` | Add explicit `write_cache_miss` and returned bytes per role. Count one outcome per attempted nonempty local read or vector lookup. Bypass is neither outcome. |
| Did another tier serve the miss? | `store_fetch_elapsed` and the range/byte accounting pattern below | Record ranges, bytes and elapsed separately for shared cache and origin store. Attribute only missing pieces to origin. |

[ParquetFetchMetricsData](../src/mito2/src/sst/parquet/row_group.rs) and
[StorageReadMetrics](../src/mito2/src/sst/parquet/push_decoder.rs) are the
reference. Extract a small common accumulator if its timing semantics fit.
Parquet measures a first-to-last interval within a fetch and increments
`cache_miss` when remote ranges exist. A local miss can hit shared cache.
Do not alias that counter to a write-cache miss or time an entire scan with
one interval. Document elapsed as accumulated per-fetch time, including
overlap across tasks. Reuse existing global file/index dashboards for
correlation only. Concurrent queries invalidate global counter deltas.

Instrument [ObjectReader and PartArea](../src/mito2/src/cache/columnar.rs)
where the source is known. Cover single reads, vector reads, local windows,
page loaders, partial shared hits and direct origin fallback. Count actual
foreground reads once, including metadata if covered, and document coverage.
Exclude background refills. Keep attribution on the initiating scan, including
when readers are cloned or loads are shared. Avoid retaining partition metrics
in cached descriptors. Reuse the existing reporters and leave the unmeasured
path free of extra allocations and locks.

## 2. Separate discovery from sample scanning

In [the preparation loop](../src/mito2/src/read/series_scan/prepared.rs),
measure the existing discovery wait once and accumulate the same duration
into either `columnar_prepare_index_discovery_wall` or
`columnar_prepare_mem_discovery_wall` using `index_range.is_some()`.
Keep `columnar_prepare_discovery_wall` as the total. These measure time
awaiting batches, including read-ahead effects. Count shared preparation
once per execution. Other partitions report acquisition wait separately.

Reuse `prepare_index_readers`, `prepare_sample_readers`, `prepare_series_indexes`,
`prepare_unique_series` and `prepare_fallback_duplicate_keys`.
[open_sources](../src/mito2/src/read/series_scan/prepared/narthex.rs) adds
memory sources to both reader lists. For this path, derive persisted sample
readers as `prepare_sample_readers - (prepare_series_indexes - prepare_index_readers)`.
File lists are candidates. Opened files may never serve payload. If needed,
count first payload use per persisted file across partitions separately.
The truncated `top_file_metrics` list cannot supply that count.

Keep `mem_scan_cost`, `mem_prefilter_cost`, `mem_prefilter_rows_filtered`,
`mem_series` and `mem_rows`. Prefiltering accounts for about 95% of summed
mem scan time in the capture. It is included in scan cost. Five active
partitions in D reported identical series counts. Check for repeated work
with a targeted test before changing the scan.

## 3. Verify and decide what to optimize

- Test both file roles with disabled cache, page hit, local hit, local miss
  with shared hit, mixed shared/origin ranges, and cold origin. Use a counting
  test store. A local hit must show zero origin bytes. A shared hit after a
  local miss must show a miss and zero origin bytes. Cover direct local
  windows, coalescing, concurrent scans and early stream drop.
- Parse verbose output for persisted-only, memory-only and mixed scans.
  Check old keys, omitted zeros, distinct role keys, discovery split totals
  and no multiplication by partition count. Verify identical query results.
  Run `cargo nextest run -p mito2` and the relevant enterprise tests for
  shared cache paths. Exercise a focused TQL ANALYZE VERBOSE sqlness case.
- Replay equivalent cold and warm queries. Compare per-region wall time,
  source bytes and elapsed, block pruning and memtable work. Use the slowest
  region for latency and partition sums for work.
- If filter reads dominate, use a bounded diagnostic or benchmark to measure
  bytes and surviving rows by predicate. Test selective equality before regex
  and evaluate block pruning in the [series reader](../src/mito2/src/series_index/columnar/reader.rs).
  Avoid unbounded label names in exported metrics. If repeated memtable work
  dominates, benchmark reuse of selected IDs or masks across partitions.
  If origin dominates, examine cache residency and file overlap first.
