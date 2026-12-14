# Does preparing series indexes slow ingestion?

[Flush tracker](NARTHEX_FLUSH_TRACKER.md) · [Writer experiments and PRs](NARTHEX_FLUSH_REVIEW.md)

**Keep the prototype separate.** When the compactor produced encoded parts, early preparation made ingestion 0.91% slower in one pair and 0.25% slower in the reversed pair. Both p95s rose. Two pairs show no large regression here, but cannot exclude a small one. Whole data flush time fell only 3.1%, below the 10% cutoff.

## Matched comparison with encoded parts

Means of two 100-million-sample runs per setting at an eight-part merge threshold. Latencies and part timings average the corresponding per-run percentiles. Lower is better except for throughput.

| Measure | Build at flush | Prepare during compaction | Change |
|---|---:|---:|---:|
| Load wall time, s | 773.58 | 778.06 | +0.58% |
| Wall time through final flush, s | 774.31 | 778.78 | +0.58% |
| Samples/s | 129,269 | 128,526 | −0.58% |
| Request p50, ms | 739 | 741 | +0.36% |
| Request p95, ms | 1,013 | 1,042 | +2.87% |
| Request p99, ms | 1,108 | 1,120 | +1.04% |
| Load CPU, core-s per million | 17.208 | 17.247 | +0.23% |
| CPU through flush, core-s per million | 17.226 | 17.263 | +0.21% |
| Median encoder write time, ms | 267.0 | 481.9 | +80.5% |
| Median encoded-part flush, ms | 449.9 | 86.6 | −80.8% |
| Median region flush with encoded parts, ms | 823.4 | 797.8 | −3.1% |
| Sum of data region flush times, s | 67.77 | 65.66 | −3.1% |

Flush reused **166 of 166 prepared parts** across the two runs. Each covered 800,000 rows and retained 4.43 MiB of additional index data on average. Matching file IDs showed no discarded preparations. This workload leaves replacement risk on other workloads open.

The [flush implementation](https://github.com/evenyag/greptimedb/blob/ebdbe93ed8d7649ab5f3387312e2a277304e5f2b/src/mito2/src/flush.rs#L941-L1126) schedules streaming and encoded sources together and waits for both. Only 66.4 million rows per preparation run took the encoded path. Reducing the time to upload samples and publish the prepared index left the remaining streaming work in the same flush. The encoded-part timing excludes time waiting for a permit. Encoder write time comes from the encoder's write timer and excludes the full merge.

## All runs in execution order

The default 16-part threshold never triggered a merge. The 1 GiB write buffer forced 90 data flushes of 1.1 million rows each in both runs, after just 11 requests apiece. Treat the 1.2% difference as run variation. The second setting changes only the merge threshold to exercise the proposed code.

| Run | Threshold | Prepare | Load s | Last flush s | Through flush s | Samples/s | p50 / p95 / p99 ms | CPU s/M |
|---|---:|---|---:|---:|---:|---:|---|---:|
| 1 | 16 | Off | 759.76 | 0.777 | 760.54 | 131,620 | 731 / 982 / 1,094 | 13.55 |
| 2 | 16 | On | 750.82 | 0.750 | 751.58 | 133,187 | 730 / 947 / 1,076 | 13.51 |
| 3 | 8 | On | 780.18 | 0.759 | 780.94 | 128,175 | 741 / 1,049 / 1,119 | 17.29 |
| 4 | 8 | Off | 773.18 | 0.679 | 773.86 | 129,336 | 737 / 1,010 / 1,098 | 17.07 |
| 5 | 8 | Off | 773.98 | 0.782 | 774.76 | 129,202 | 741 / 1,016 / 1,118 | 17.35 |
| 6 | 8 | On | 775.94 | 0.680 | 776.62 | 128,877 | 742 / 1,035 / 1,120 | 17.21 |

| Run | Encoded / reused | Data flushes | Data flush s | Flush GB | SST compactions | Compaction s | Peak cgroup MiB | Peak RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 / 0 | 94 | 98.23 | 3.746 | 21 | 359.1 | 3,752 | 1,870 |
| 2 | 0 / 0 | 94 | 98.74 | 3.746 | 21 | 357.3 | 4,716 | 1,902 |
| 3 | 83 / 83 | 86 | 65.73 | 4.646 | 36 | 549.8 | 5,093 | 2,504 |
| 4 | 82 / 0 | 85 | 67.73 | 4.625 | 35 | 541.8 | 5,497 | 2,890 |
| 5 | 83 / 0 | 86 | 67.81 | 4.647 | 36 | 551.7 | 5,826 | 2,942 |
| 6 | 83 / 83 | 86 | 65.58 | 4.647 | 36 | 548.4 | 5,281 | 2,601 |

**Keep the default threshold.** Even with preparation off, lowering it coincided with about 27% more CPU per million samples, 24% more reported flush bytes and substantially more SST compaction. This is a separate cost from the small difference between the two eight-part settings.

## Method and checks

- Used one release build of the [prototype](https://github.com/evenyag/greptimedb/tree/ebdbe93ed8d7649ab5f3387312e2a277304e5f2b) on top of the IPC experiment. A benchmark-only switch toggled preparation at the bulk compactor. Logs recorded encode, reuse and flush by file ID. The control built indexes at flush. This isolates preparation from the earlier PRs.
- Each run started an empty standalone Narthex physical metric table with fresh WAL and storage, four CPUs, 6 GiB cgroup memory, no swap and normal compaction. Only runs 3–6 set `GREPTIME_BULK_MERGE_THRESHOLD=8`. No profiling or query traffic during load.
- Replayed SHA-256 verified o11ybench k8s-medium payloads 0–999 in timestamp-major order, one Snappy remote write at a time over loopback. Dataset ID `663cbe03eb11f4b88a8bf869f14f5db1674e9be7b8bf43345cb64e3a74c32d82`. Load includes reading the prewarmed files. Through-flush time includes a counter scrape and `ADMIN flush_table('greptime_physical_table')`.
- Every run returned 1,000 HTTP 204s. The remote-write counter increased by 100 million and data-region flush logs summed to 100 million rows per run. All final SQL calls succeeded. No OOMs or load errors. These checks cover counts, without a full readback.
- Flush times sum data-region success log costs. GB uses `greptime_mito_flush_bytes_total` including metadata, before compaction. Compaction counts and seconds use `greptime_mito_compaction_total_elapsed` through final flush. Background work overlaps ingestion. Peak cgroup memory includes cache.
- One SST compaction remained in flight at each final snapshot. All six processes exited with status zero. Each logged one file-purge scheduling error after shutdown began. Timings exclude shutdown and draining maintenance.
