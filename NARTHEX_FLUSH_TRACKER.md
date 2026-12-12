# Narthex flush performance

**Status** · Six optimizations cut wall time by **80.8% streaming** and **77.5% bulk** in memory. The next experiment shares Arrow key buffers between the input and the bulk memtable.

**Goal** · Bring synchronous samples plus series publication close to flat Parquet. The provisional target is 1.20× Parquet wall time. Both paths are still above it.

## Complete writer comparison

Median wall milliseconds. Each ratio uses the flat writer from the same run and sink. Bulk includes memtable encoding, upload and series publication.

| Path | Sink | Original ms | Latest ms | Reduction | Flat ms | Wall / flat | CPU / flat |
|---|---|---:|---:|---:|---:|---:|---:|
| Streaming | Memory | 2,281 | 437 | 80.8% | 328 | 1.33× | 1.33× |
| Bulk | Memory | 2,542 | 572 | 77.5% | 370 | 1.55× | 1.55× |
| Streaming | Disk | 2,468 | 509 | 79.4% | 351 | 1.45× | 1.41× |
| Bulk | Disk | 2,763 | 669 | 75.8% | 387 | 1.73× | 1.70× |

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

The validated prefix change earned its place on streaming. The IPC change targets bulk. Its **12% larger bulk samples file** is the main tradeoff. Changed series block boundaries added 0.34% to the index. The existing file formats, exact sample keys and synchronous publication are preserved.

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
| Memory | Flat | 328 | 323–331 | 328 | 576 |
| Memory | Both files | 437 | 433–442 | 437 | 576 |
| Memory | Bulk flat | 370 | 364–378 | 370 | 576 |
| Memory | Bulk both files | 572 | 569–577 | 572 | 767 |
| Disk | Flat | 351 | 345–384 | 336 | 543 |
| Disk | Both files | 509 | 509–544 | 474 | 543 |
| Disk | Bulk flat | 387 | 384–608 | 373 | 543 |
| Disk | Bulk both files | 669 | 667–683 | 633 | 771 |

Peak is the median process high-water mark reset before each trial. It includes the fixture and allocator retention. Separate glibc runs counted malloc, calloc, realloc and posix_memalign between CPU timer reads. Streaming fell from 8,245,595 to 91,358 allocator calls and bulk from 9,433,508 to 97,551.

## Where time went

| Observation | Decision |
|---|---|
| Baseline streaming pprof attributed 49% to identity and labels, 40% to series blocks and 8% to samples. Samples alone took 201 ms. | Visit present labels once and build dictionaries in place. |
| The L0 has 7.29M labels, averaging 17.93 present out of 78 configured tags. Repeated values and ID layouts are common. | Check IDs and encoded bytes before reuse. Validate changed layouts and retain exact keys. |
| After prefix reuse, 233 of 358 bulk CPU samples were in the samples writer. | Reuse the streaming IPC layout policy for short series. Keep grouped encoding for long series. |
| After IPC, copying the raw keys alone took about 110 ms. | Test sharing dense buffers and compacting sparse slices. |
| After code caching, 106 of 191 streaming CPU samples were in the samples writer. | Compression is the largest remaining cost. Faster Zstd levels saved only 20–33 ms in an isolated key-chunk run and increased bytes. Leave compression unchanged. |
| Counting series took 3 of 753 baseline streaming CPU samples. | Defer shared boundary detection. |

Profiles are separate 199 Hz pprof captures. Sample counts describe captured stacks. The profiler excludes libc, so copies can be underrepresented. Isolated experiments are excluded from writer timings.

## Plan and verification

| Phase | Status |
|---|---|
| 1. Establish baseline | Complete for streaming and bulk, memory and local disk |
| 2. Optimize | Six accepted commits on local branch `perf/narthex-flush`. Buffer sharing in progress |
| 3. Compare | Seven measured trials per case after two warmups. Rotate case order each iteration |
| 4. Validate | Full fixture round trips, 250 focused mito2 tests and 67 codec tests passed. Broader coverage deferred |

Round trips check ordering, exact keys, row counts, timestamps, sequences, operations and values outside timing. Focused tests include cancelled writes, retries and resident IPC reads across pages and parts. Deferred work includes other workloads, SQL replay, sustained ingestion and full workspace checks.

### Reproduce

Start from [9877c5e9](https://github.com/GreptimeTeam/greptimedb/tree/9877c5e9ccfec087329105d8db6c725638acf4b9) with the local benchmark commit or a measured descendant. Linux, AMD EPYC 7T83, 8 vCPUs, Rust 1.98.1 release. The handoff L0 at edit 1017 contains 1,000,000 rows and 406,610 exact series. Reconstruct identical sorted 8,192-row Arrow batches once. Disable optional auxiliary indexes. Use a fresh destination per trial and include finalization. Exclude source reconstruction, cleanup, verification and profiling.

```sh
export FLUSH_FIXTURE="$HOME/bench-runs/o11ybench/narthex-flush-9877c5e9"
export FLUSH_CASES=Flat,Both,BulkFlat,BulkBoth
cargo test --release -p mito2 --lib bench_narthex_flush -- --ignored --nocapture
```

For disk, set `FLUSH_DISK=1` and point `TMPDIR` to an existing ext4 directory. Disk results use buffered writes. For profiles, set `FLUSH_CASES=Both,BulkBoth`, `FLUSH_RUNS=3` and `FLUSH_PROFILE` to an existing directory. Add `Samples` to the cases for the streaming diagnostic. Local logs and profiles live under `~/bench-runs/narthex-results/`.
