# Narthex flush performance

**Status** · Single-pass label traversal cut wall time by **17.6%** for streaming and **14.6%** for bulk in memory. The next experiment builds dictionaries directly because series blocks now account for half the streaming CPU samples.

**Goal** · Write samples and the synchronous series index in at most 1.20× flat Parquet wall time. Keep changes that reduce median complete-writer wall time by at least 10% over the previous accepted revision. Track CPU, memory and file sizes alongside elapsed time.

## Writer results

Lower is better. Ratios use the fixed Parquet baseline for each path and sink. All times are median wall milliseconds.

| Path | Sink | Parquet ms | Narthex baseline ms | Best ms | Best / flat |
|---|---|---:|---:|---:|---:|
| Streaming | Memory | 342 | 2,281 | 1,881 | 5.50× |
| Bulk | Memory | 372 | 2,542 | 2,170 | 5.83× |
| Streaming | Disk | 361 | 2,468 | 1,947 | 5.40× |
| Bulk | Disk | 389 | 2,763 | 2,158 | 5.55× |

### Optimization history

| Revision | Streaming ms | Bulk ms | Streaming gain | Bulk gain | Decision |
|---|---:|---:|---:|---:|---|
| Baseline · `9aa6e14ff` | 2,281 | 2,542 | — | — | Reference |
| Sparse labels · `41f117a2e` | 1,881 | 2,170 | 17.6% | 14.6% | Keep |

Gains compare each memory run with its accepted parent. The first change cut disk time by 21.1% and 21.9% respectively. File sizes stayed identical.

### Baseline in memory

| Writer | Median ms | Range ms | CPU ms | Data MiB | Series MiB |
|---|---:|---:|---:|---:|---:|
| Flat | 342 | 336–355 | 342 | 10.61 | — |
| Samples only | 201 | 199–208 | 201 | 36.71 | — |
| Samples + series | 2,281 | 2,276–2,344 | 2,281 | 36.71 | 3.72 |
| Bulk flat | 372 | 358–384 | 372 | 10.50 | — |
| Bulk samples + series | 2,542 | 2,515–2,557 | 2,542 | 32.79 | 3.72 |

### CPU profile

Two separate 199 Hz pprof runs per path. Stack groups are mutually exclusive. The streaming profile recorded 171 of 753 samples in the sparse offset lookup alone.

| Revision | Identity and labels | Series blocks | Samples writer | Other |
|---|---:|---:|---:|---:|
| Baseline streaming | 48.9% | 40.0% | 8.1% | 3.1% |
| Baseline bulk | 46.7% | 32.4% | 18.1% | 2.8% |
| Sparse labels, streaming | 33.6% | 49.7% | 11.6% | 5.1% |
| Sparse labels, bulk | 29.1% | 43.7% | 25.1% | 2.2% |

## Plan

| Step | Deliverable | Status |
|---|---|---|
| 1. Establish a baseline | Verify the fixture, time both writer paths and profile CPU separately | Complete |
| 2. Optimize | Start with the largest measured cost, then profile again | In progress |
| 3. Compare | Measure each commit against its accepted parent and confirm on disk | First change confirmed |
| 4. Validate | Check exact keys, values, counts and focused writer tests | Baseline round trips passed |

Keep one commit per optimization on `perf/narthex-flush`. Save rejected experiments on local `backup/narthex-flush/*` branches. Avoid extra parallelism, hardware-specific code and assumptions about the fixture's label distribution.

## Experiments

| Candidate | Status | Evidence |
|---|---|---|
| Sparse label traversal | Accepted | 17.93 present labels per series across 78 configured tags |
| Direct column builders | In progress | Collecting each tag column revisits all rows |
| Shared series boundaries | Low priority | Series counting took 3 of 753 streaming samples |

## Method and validation

- Pinned base [9877c5e9](https://github.com/GreptimeTeam/greptimedb/tree/9877c5e9ccfec087329105d8db6c725638acf4b9). L0 edit 1017 declares 1,000,000 samples and 406,610 series. Read-back verified every exact key, row count and all five cases.
- Local harness `9aa6e14ff` on `perf/narthex-flush`. Rust 1.98.1 release, AMD EPYC 7T83, 8 vCPUs. Reconstruct 8,192-row flat Arrow batches with dictionary keys. Disable optional auxiliary indexes. Disk uses a fresh directory on ext4 via TMPDIR, with normal buffered file writes.
- Use two warmups and seven interleaved timings per case. Measure samples alone for attribution.
- Feed identical sorted batches to fresh writers. Include finalization and all writes. Bulk includes memtable encoding and upload. Keep reads, verification, cleanup and profiling outside measured trials.
- Preserve exact sparse keys, sample keys on disk and synchronous publication. Check round trips and focused tests during development.
- Deferred until follow-up validation are broader workloads, compatibility and failure injection, full workspace checks, SQL replay and sustained ingestion.
