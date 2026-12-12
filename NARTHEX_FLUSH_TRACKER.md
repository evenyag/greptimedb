# Narthex flush performance

**Status** · Four changes cut streaming time **77.8%** and bulk time **64.7%** in memory. The latest paired comparison is **506 vs 350 ms** streaming and **898 vs 373 ms** bulk. Both exceed the 1.20× target.

**Goal** · Write samples and the synchronous series index in at most 1.20× flat Parquet wall time. Keep changes that reduce median complete-writer wall time by at least 10% over the previous accepted revision. Track CPU, memory and file sizes alongside elapsed time.

## Writer results

Lower is better. Ratios use the fixed Parquet baseline for each path and sink. All times are median wall milliseconds.

| Path | Sink | Parquet ms | Narthex baseline ms | Best ms | Best / flat |
|---|---|---:|---:|---:|---:|
| Streaming | Memory | 342 | 2,281 | 506 | 1.48× |
| Bulk | Memory | 372 | 2,542 | 898 | 2.41× |
| Streaming | Disk | 361 | 2,468 | 577 | 1.60× |
| Bulk | Disk | 389 | 2,763 | 968 | 2.49× |

### Optimization history

| Revision | Streaming ms | Bulk ms | Streaming gain | Bulk gain | Decision |
|---|---:|---:|---:|---:|---|
| Baseline · `9aa6e14ff` | 2,281 | 2,542 | — | — | Reference |
| Sparse labels · `41f117a2e` | 1,881 | 2,170 | 17.6% | 14.6% | Keep |
| Direct dictionaries · `80384815e` | 892 | 1,280 | 52.6% | 41.0% | Keep |
| Reuse positions and codes · `f4655ca79` | 598 | 990 | 32.9% | 22.6% | Keep |
| Validated ID prefixes · `958993308` | 506 | 898 | 15.5% | 9.3% | Keep for streaming |

Gains compare each memory run with its accepted parent. The first change cut disk time by 21.1% and 21.9% respectively. The second cut disk time by 50.4% and 37.3%. Samples stayed the same size. Different block boundaries grew the series file from 3,904,610 to 3,917,890 bytes (+0.34%).

### In-memory checks

| Writer | Median ms | Range ms | CPU ms | Data MiB | Series MiB |
|---|---:|---:|---:|---:|---:|
| Flat | 342 | 336–355 | 342 | 10.61 | — |
| Samples only | 201 | 199–208 | 201 | 36.71 | — |
| Samples + series | 2,281 | 2,276–2,344 | 2,281 | 36.71 | 3.72 |
| Bulk flat | 372 | 358–384 | 372 | 10.50 | — |
| Bulk samples + series | 2,542 | 2,515–2,557 | 2,542 | 32.79 | 3.72 |
| Direct streaming | 892 | 878–910 | 892 | 36.71 | 3.74 |
| Direct bulk | 1,280 | 1,267–1,303 | 1,280 | 32.79 | 3.74 |
| Reuse, streaming | 598 | 596–607 | 598 | 36.71 | 3.74 |
| Reuse, bulk | 990 | 983–995 | 990 | 32.79 | 3.74 |

### CPU profile

Two separate 199 Hz pprof runs per path. Stack groups are mutually exclusive. The streaming profile recorded 171 of 753 samples in the sparse offset lookup alone.

| Revision | Identity and labels | Series blocks | Samples writer | Other |
|---|---:|---:|---:|---:|
| Baseline streaming | 48.9% | 40.0% | 8.1% | 3.1% |
| Baseline bulk | 46.7% | 32.4% | 18.1% | 2.8% |
| Sparse labels, streaming | 33.6% | 49.7% | 11.6% | 5.1% |
| Sparse labels, bulk | 29.1% | 43.7% | 25.1% | 2.2% |

The direct writer now builds dictionaries during label traversal. In three fresh streaming profiles, 116 of 459 samples were in dictionary append, 90 in other hash lookups and 61 in string decoding. These overlap the old stage boundaries, so they are reported separately.

## Plan

| Step | Deliverable | Status |
|---|---|---|
| 1. Establish a baseline | Verify the fixture, time both writer paths and profile CPU separately | Complete |
| 2. Optimize | Start with the largest measured cost, then profile again | In progress |
| 3. Compare | Measure each commit against its accepted parent and confirm on disk | Four changes confirmed |
| 4. Validate | Check exact keys, values, counts and focused writer tests | Round trips and 128 writer and 67 codec tests passed |

Keep one commit per optimization on `perf/narthex-flush`. Save rejected experiments on local `backup/narthex-flush/*` branches. Avoid extra parallelism, hardware-specific code and assumptions about the fixture's label distribution.

## Experiments

| Candidate | Status | Evidence |
|---|---|---|
| Sparse label traversal | Accepted | 17.93 present labels per series across 78 configured tags |
| Direct column builders | Accepted | Collecting each tag column revisits all rows |
| Reuse positions and codes | Accepted | Verify column IDs and encoded bytes on every hit |
| Reduce duplicate lookups | Accepted | Offset and label parsing still account for 46 of 271 streaming samples |
| Short-series bulk IPC pages | In progress | Samples account for 233 of 358 bulk CPU samples |
| Shared series boundaries | Deferred | Series counting took 3 of 753 streaming samples |

## Method and validation

- Pinned base [9877c5e9](https://github.com/GreptimeTeam/greptimedb/tree/9877c5e9ccfec087329105d8db6c725638acf4b9). L0 edit 1017 declares 1,000,000 samples and 406,610 series. Read-back verified every exact key, row count and all five cases.
- Local harness `9aa6e14ff` on `perf/narthex-flush`. Rust 1.98.1 release, AMD EPYC 7T83, 8 vCPUs. Reconstruct 8,192-row flat Arrow batches with dictionary keys. Disable optional auxiliary indexes. Disk uses a fresh directory on ext4 via TMPDIR, with normal buffered file writes.
- Use two warmups and seven interleaved timings per case. Measure samples alone for attribution.
- Feed identical sorted batches to fresh writers. Include finalization and all writes. Bulk includes memtable encoding and upload. Keep reads, verification, cleanup and profiling outside measured trials.
- Preserve exact sparse keys, sample keys on disk and synchronous publication. Check round trips and focused tests during development.
- Deferred until follow-up validation are broader workloads, compatibility and failure injection, full workspace checks, SQL replay and sustained ingestion.
