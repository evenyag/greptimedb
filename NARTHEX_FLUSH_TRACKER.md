# Narthex flush performance

**[Review results, PR links and flush-only measurements](NARTHEX_FLUSH_REVIEW.md)** · [PR 1](https://github.com/GreptimeTeam/greptimedb/pull/11191) merged. [PR 2](https://github.com/GreptimeTeam/greptimedb/pull/11192) is a standalone draft against main. The updated disk benchmark shows a 58.1% reduction in encoded-part flush time. PR 3 and earlier index preparation remain separate.

**[Sustained ingestion results](NARTHEX_INGESTION.md)** · Six 100M-sample o11ybench runs completed. Defaults produced no encoded parts. At an eight-part threshold, early preparation cut encoded-part flush time by 80.8% and aggregate data flush time by 3.1%. Ingestion took 0.58% longer and p95 rose 2.87%. Keep preparation experimental and retain the default threshold.

**Status** · Seven optimizations cut median memory wall time by **80.8% streaming** and **81.6% bulk**. Disk time fell by about 80% on both paths. The largest gain came from building tag dictionaries while visiting sparse labels.

**Goal** · Bring synchronous samples plus series publication close to flat Parquet. The provisional target is 1.20× Parquet wall time. Both paths are still above it.

## Complete writer comparison

Median wall milliseconds. Each ratio uses the flat writer from the same run and sink. Bulk includes memtable encoding, upload and series publication.

| Path | Sink | Original ms | Latest ms | Reduction | Flat ms | Wall / flat | CPU / flat |
|---|---|---:|---:|---:|---:|---:|---:|
| Streaming | Memory | 2,281 | 438 | 80.8% | 329 | 1.33× | 1.33× |
| Bulk | Memory | 2,542 | 468 | 81.6% | 382 | 1.23× | 1.23× |
| Streaming | Disk | 2,468 | 506 | 79.5% | 339 | 1.49× | 1.45× |
| Bulk | Disk | 2,763 | 545 | 80.3% | 379 | 1.44× | 1.39× |

The final comparison pools three memory runs and two disk runs with the same four cases. Each run has two warmups and seven timed trials per case. The memory bulk ratios by run were 1.17×, 1.23× and 1.23×. Both disk runs included ordinary buffered writes. All disk outliers are retained. Repeating the disk run moved the streaming and bulk medians by less than 3 ms.

### What changed

Keep changes that cut median memory wall time by at least 10% on the targeted path. Each gain compares with the previous row. Disk columns give the independent confirmation in milliseconds.

| Local commit | Stream ms | Gain | Bulk ms | Gain | Disk stream | Disk bulk |
|---|---:|---:|---:|---:|---:|---:|
| Benchmark baseline · `9aa6e14ff` | 2,281 | — | 2,542 | — | 2,468 | 2,763 |
| Visit only present labels · `41f117a2e` | 1,881 | 17.6% | 2,170 | 14.6% | 1,947 | 2,158 |
| Build dictionaries directly · `80384815e` | 892 | 52.6% | 1,280 | 41.0% | 967 | 1,354 |
| Reuse positions and last codes · `f4655ca79` | 598 | 32.9% | 990 | 22.6% | 680 | 1,070 |
| Reuse validated ID prefixes · `958993308` | 506 | 15.5% | 898 | 9.3% | 577 | 968 |
| Use IPC for short bulk series · `f197cdb90` | 508 | -0.5% | 650 | 27.6% | 575 | 736 |
| Cache nonconsecutive codes · `95b64b2a8` | 437 | 13.9% | 572 | 12.0% | 509 | 669 |
| Share dense Arrow key buffers · `ab8666ef5` | 438 | -0.2% | 468 | 18.2% | 506 | 545 |

The validated prefix change earned its place on streaming. IPC and buffer sharing target bulk. The **12% larger bulk samples file** is the main tradeoff. Changed series block boundaries added 0.34% to the index. The existing file formats, exact sample keys and synchronous publication are preserved.

| Output | Original MiB | Latest MiB |
|---|---:|---:|
| Streaming flat | 10.61 | 10.61 |
| Bulk flat | 10.50 | 10.50 |
| Streaming samples | 36.71 | 36.71 |
| Bulk samples | 32.79 | 36.71 |
| Series, either path | 3.72 | 3.74 |

### Latest measurements

| Sink | Writer | Median ms | Range ms | Process CPU ms | Peak MiB |
|---|---|---:|---:|---:|---:|
| Memory | Flat | 329 | 320–334 | 329 | 575 |
| Memory | Both files | 438 | 432–451 | 438 | 575 |
| Memory | Bulk flat | 382 | 366–394 | 382 | 575 |
| Memory | Bulk both files | 468 | 445–475 | 468 | 612 |
| Disk | Flat | 339 | 331–638 | 325 | 556 |
| Disk | Both files | 506 | 503–1348 | 471 | 556 |
| Disk | Bulk flat | 379 | 369–716 | 365 | 556 |
| Disk | Bulk both files | 545 | 539–1109 | 506 | 592 |

Peak is the median process high-water mark reset before each trial. It includes the fixture and allocator retention. Separate glibc runs counted malloc, calloc, realloc and posix_memalign between CPU timer reads. Streaming fell from 8,245,595 to 91,358 allocator calls and bulk from 9,433,508 to 97,652.

## Where time went

| Observation | Decision |
|---|---|
| Baseline streaming pprof attributed 49% to identity and labels, 40% to series blocks and 8% to samples. Samples alone took 201 ms. | Visit present labels once and build dictionaries in place. |
| The L0 has 7.29M labels, averaging 17.93 present out of 78 configured tags. Repeated values and ID layouts are common. | Check IDs and encoded bytes before reuse. Validate changed layouts and retain exact keys. |
| After prefix reuse, 233 of 358 bulk CPU samples were in the samples writer. | Reuse the streaming IPC layout policy for short series. Keep grouped encoding for long series. |
| After IPC, copying the raw keys alone took about 110 ms. | Share dense buffers and compact sparse slices. The pooled bulk gain is 18.2%. |
| Final profiles attributed 88 of 190 streaming and 115 of 206 bulk CPU samples to the samples writer. | Compression is the largest remaining cost. Faster Zstd levels saved only 20–33 ms in an isolated key-chunk run and increased bytes. Leave compression unchanged. |
| Counting series took 3 of 753 baseline streaming CPU samples. | Defer shared boundary detection. |

Profiles are separate 199 Hz pprof captures. Sample counts describe captured stacks. The profiler excludes libc, so copies can be underrepresented. Isolated experiments are excluded from writer timings. A separate five-case memory check measured samples alone at 201 ms, streaming at 434 vs 325 ms and bulk at 467 vs 363 ms.

## Plan and verification

| Phase | Status |
|---|---|
| 1. Establish baseline | Complete for streaming and bulk, memory and local disk |
| 2. Optimize | Seven accepted commits on local branch `perf/narthex-flush`. No additional workers or hardware-specific optimizations |
| 3. Compare | Seven measured trials per case after two warmups. Rotate case order each iteration |
| 4. Validate | Fixture round trips and both release library suites passed. 3,230 mito2 tests, 2 ignored benchmarks and 67 codec tests |

Measured code ends at `ab8666ef5`. The subsequent commit `1967ef976` only formats a benchmark assertion. Round trips check ordering, exact keys, row counts, timestamps, sequences, operations and values outside timing. Focused tests include cancelled writes, retries and resident IPC reads across pages and parts. Deferred work includes other workloads, SQL replay, sustained ingestion and full workspace checks.

### Remaining gap

Reaching 1.20× requires another 44 ms streaming and 10 ms bulk in memory, or 99 ms streaming and 90 ms bulk on disk. Key compression and label processing remain the main CPU costs. Both files together occupy 40.45 MiB versus about 10.5 MiB for flat Parquet. The next step is to profile a second workload and separate compression from sink time before considering a layout change.

### Reproduce

Start from [9877c5e9](https://github.com/GreptimeTeam/greptimedb/tree/9877c5e9ccfec087329105d8db6c725638acf4b9) with the local benchmark commit or a measured descendant. Linux, AMD EPYC 7T83, 8 vCPUs, Rust 1.98.1 release. The handoff L0 at edit 1017 contains 1,000,000 rows and 406,610 exact series. Reconstruct identical sorted 8,192-row Arrow batches once. Disable optional auxiliary indexes. Use a fresh destination per trial and include finalization. Exclude source reconstruction, cleanup, verification and profiling.

```sh
export FLUSH_FIXTURE="$HOME/bench-runs/o11ybench/narthex-flush-9877c5e9"
export FLUSH_CASES=Flat,Both,BulkFlat,BulkBoth
cargo test --release -p mito2 --lib bench_narthex_flush -- --ignored --nocapture
```

For disk, set `FLUSH_DISK=1` and point `TMPDIR` to an existing ext4 directory. Disk results use buffered writes. For profiles, set `FLUSH_CASES=Both,BulkBoth`, `FLUSH_RUNS=3` and `FLUSH_PROFILE` to an existing directory. Add `Samples` to the cases for the streaming diagnostic. Local logs and profiles live under `~/bench-runs/narthex-results/`.
