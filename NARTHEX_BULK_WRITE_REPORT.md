# Narthex bulk write performance report

[Benchmark tracker on evenyag/greptimedb](https://github.com/evenyag/greptimedb/blob/docs/narthex-bulk-write-tracker/NARTHEX_BULK_WRITE_TRACKER.md) · [Porting handoff](NARTHEX_BULK_WRITE_PORTING.md) · [Measurement snapshot](https://github.com/evenyag/greptimedb/blob/eda6564125b4b560f685f7e0cdebbbadbdaa9a30/NARTHEX_BULK_WRITE_TRACKER.md)

**Narthex SST write time fell 77.3% in the frontend replay.** Total replay time fell 59.8%, CPU time fell 59.8%, and peak RSS fell 7.6%. The six changes use portable Rust with no explicit SIMD or extra writer threads. Parquet remains faster by a factor of 3.48 in the writer and 1.90 overall.

## Frontend benchmark

The replay shuffled 960,000 rows with seed 1729, grouped them into 4,096-row requests and wrote one window to an in-memory object store. Timing starts with prepared requests and includes appending, finishing batches and writing SSTs. It excludes decoding the fixture, network transport, DDL and datanode notification. Each value is the median of nine trials after two warmups, alternating formats.

| Metric | Original Narthex | Optimized Narthex | Parquet in optimized build |
|---|---:|---:|---:|
| Series and samples together, or one Parquet SST | 7,489 ms | 1,703 ms | 489 ms |
| Total frontend replay | 9,857 ms | 3,960 ms | 2,084 ms |
| Process CPU, all threads | 9,854 ms | 3,959 ms | 2,084 ms |
| Peak RSS including prepared input | 1,679 MiB | 1,551 MiB | 1,664 MiB |
| Output bytes | 92,506,172 | 85,507,250 | 31,468,389 |

The writer accounts for about 1.21 seconds of the remaining 1.88-second gap. Appending requests took 1,761 ms for Narthex and 1,081 ms for Parquet. UTF-8 label validation accounted for 14.6% of optimized frontend CPU samples. Any change there must preserve rejection of invalid requests before staging rows.

## What worked

The largest gain came from submitting a whole series block in one scatter/gather write. OpenDAL had repeatedly scanned the lengths of queued buffers. That work fell from 57.8% to 0.7% of CPU samples in diagnostic runs.

The following results isolate each change on **sorted writer input**. Improvements compare consecutive versions. The standalone harness and frontend have different compiler settings and allocators. Use the frontend table above to estimate the effect on ingestion.

| Step | Change | Pair time | Time saved vs previous | Extra live heap |
|---|---|---:|---:|---:|
| 0 | Original writer | 16,006 ms | — | 124.3 MiB |
| 1 | Submit one write per series block | 4,740 ms | 70.4% | 122.2 MiB |
| 2 | Size blocks by active tags | 3,103 ms | 34.5% | 107.1 MiB |
| 3 | Visit and reset only populated columns | 2,659 ms | 14.3% | 105.3 MiB |
| 4 | Index strings in the encoded dictionary | 2,305 ms | 13.3% | 105.3 MiB |
| 5 | Reuse matching label positions | 2,032 ms | 11.9% | 105.3 MiB |
| 6 | Reuse bounded Zstd compression contexts | 1,810 ms | 10.9% | 105.3 MiB |

Each step cleared the 10% threshold on the primary standalone workload. Gains varied elsewhere. For example, step 6 took 249 ms versus 247 ms on the 16-point case. On local disk, the full sequence reduced write time from 15,953 to 1,870 ms. The heap figures come from separate glibc allocation runs. Frontend memory comparisons use RSS under jemalloc.

## Workload and batching

**All input is synthetic**, including metric names, label names and values. The three supplied windows have nearly identical distributions. Each contains 4,459 metrics and 928 label sets. Each metric uses a fixed subset of 12 labels and has 210–218 series. After sparse sizing, each metric fits in one block. Half the tag dictionaries contain one value, one third contain only unique values, and 65.3% of label occurrences reuse an entry overall.

A separate skewed input covered 960 metrics, 1–8,192 series per metric, 1–32 labels and two points per series. Standalone writes fell from 1,458 to 341 ms and extra heap fell from 40.8 to 27.4 MiB. Frontend replay fell from 1,962 to 957 ms, versus 569 ms for Parquet.

**Buffering more rows per SST deserves a production trial.** A single 65,536-row window took 274 ms to write. Sixteen separate 4,096-row writes would take about 1,209 ms at the measured median. That estimate excludes time waiting for data. Peak RSS including the fixture rose from 553 to 611 MiB across those window sizes. At a fixed 960,000-row window, raising individual request size from 4,096 to 65,536 barely changed write time (1,703 vs 1,705 ms).

Keep the current defaults until a representative workload confirms the trade-off between write CPU, memory and time to acknowledge a request. Multiple metrics already share a physical window while retaining separate series blocks.

## Related PRs and next steps

The [porting guide](NARTHEX_BULK_WRITE_PORTING.md#upstream-drafts) tracks [#11388](https://github.com/GreptimeTeam/greptimedb/pull/11388), [#11387](https://github.com/GreptimeTeam/greptimedb/pull/11387), [#11389](https://github.com/GreptimeTeam/greptimedb/pull/11389) and the closed [#11192](https://github.com/GreptimeTeam/greptimedb/pull/11192). The table below describes earlier revisions. The port combines [#11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) with a queue capacity trim in [#11388](https://github.com/GreptimeTeam/greptimedb/pull/11388).

**Combined port replay** On synthetic window A, the four writer drafts with [#11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) took **1,760 ms wall and 1,758 ms CPU** versus 470 ms wall for Parquet (3.74×). Extra heap was **105.3 MiB**, down 69.7 MiB from the earlier compressor adaptation. Median pair RSS was 398.8 MiB. The sample and series outputs were 58,867,757 and 26,639,493 bytes. The standalone runner used the ported writer files with the original benchmark dependencies, two warmups and nine timed writes. Heap profiling ran separately. The pair took 1,775 ms and 1,733 ms on windows B and C. All three windows passed exact read-back checks. These similar windows measure repeatability. Frontend figures come from the original experiment.

| PR | Evidence and recommendation |
|---|---|
| [evenyag #27](https://github.com/evenyag/greptimedb/pull/27) | Retain the sparse-block approach from steps 2–3. Reconcile time bounds and merge accounting on the target branch. |
| [GreptimeTeam #11192](https://github.com/GreptimeTeam/greptimedb/pull/11192) | The additional projection and caching adaptation saved 7.3–9.1% on the supplied windows and 2.5% on skew. Leave the extra caching out of this port. |
| [GreptimeTeam #11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) | Its compressor adaptation took 1,768 ms but used 175.0 MiB extra heap. The original bounded variant took 1,810 ms and 105.3 MiB. |

These comparisons cover adaptations at the revisions linked in the tracker. The fork draft was closed after [#11387](https://github.com/GreptimeTeam/greptimedb/pull/11387) replaced its writer changes. Keep Zstd level 1. Skipping compression on tiny columns helped small batches but gave no full-window gain. The optimized pair still contains 58.9 MB of samples and 26.6 MB of series data.

The [separate #11373 comparison](NARTHEX_BULK_WRITE_TRACKER.md#id-only-samples-in-pr-11373) used its own base. Removing full keys from samples reduced combined file sizes by 27.3–27.6% on A/B/C and cut write time by 6.4–8.5%. With 16 points and eight labels per series the pair was 8.8% smaller and took 21.6% longer to write.

### Repeated IDs in [#11373](https://github.com/GreptimeTeam/greptimedb/pull/11373)

The [new measurements](NARTHEX_BULK_WRITE_TRACKER.md#repeated-id-fix-in-pr-11373) include #11387. Sharing ID runs in [de83dbcbd](https://github.com/evenyag/greptimedb/commit/de83dbcbd9c2c22cd14caec70e1f4ad465625acc) and guarding collisions in [d3c7356ff](https://github.com/evenyag/greptimedb/commit/d3c7356ff3b0af6756efa4aa937e7b0000a4322d) cut 16-point Binary pair time from 338 to 232 ms, below the 252 ms full-key base. All six repeated cases beat the matched full-key writer. On the three synthetic one-point windows, the final writer was 4.2–4.5% slower than the earlier ID-only code in an interleaved check and 13.4–16.9% faster than full keys in the main run. Keep the collision guard before both sample and series statistics. Full-key fallback is possible only for legacy samples. Old readers cannot consume the new sample layouts or typed frames.

The [post-merge recheck and collision experiments](NARTHEX_BULK_WRITE_TRACKER.md#collision-guard-and-upstream-recheck) use both #11387 and #11389. ID-only writes saved 19.3–21.1% versus full keys across A/B/C and kept the 43.0–43.3% sample size reduction. Two further collision handling experiments stayed out of the PR. Checking order within runs helped mostly short Binary series. Reusing key bytes reduced peak heap during filtering but saved less than 5% in time.
