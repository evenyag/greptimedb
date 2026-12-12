# Narthex flush performance

**Status** · The benchmark harness is drafted and awaiting its first release build. Fixture checksums passed. The Parquet gap is still unmeasured.

**Goal** · Write samples and the synchronous series index in at most 1.20× flat Parquet wall time. Keep changes that reduce median complete-writer wall time by at least 10% over the previous accepted revision. Track CPU, memory and file sizes alongside elapsed time.

## Writer results

Lower is better. Each ratio uses Parquet on the same path and sink. A dash means unmeasured.

| Path | Sink | Parquet ms | Narthex baseline ms | Best ms | Best / flat |
|---|---|---:|---:|---:|---:|
| Streaming | Memory | — | — | — | — |
| Bulk | Memory | — | — | — | — |
| Streaming | Disk | — | — | — | — |
| Bulk | Disk | — | — | — | — |

## Plan

| Step | Deliverable | Status |
|---|---|---|
| 1. Establish a baseline | Verify the fixture, time both writer paths and profile CPU separately | In progress |
| 2. Optimize | Start with the largest measured cost, then profile again | Pending |
| 3. Compare | Measure each commit against its accepted parent and confirm on disk | Pending |
| 4. Validate | Check exact keys, values, counts and focused writer tests | Pending |

Keep one commit per optimization on `perf/narthex-flush`. Save rejected experiments on local `backup/narthex-flush/*` branches. Avoid extra parallelism, hardware-specific code and assumptions about the fixture's label distribution.

## Experiments

| Candidate | Status | Evidence |
|---|---|---|
| Sparse label traversal | Awaiting baseline | Historical profile attributed 54.7% of CPU to identity and labels |
| Direct column builders | Awaiting baseline | Historical block encoding and dictionaries took 26.6% |
| Shared series boundaries | Investigate if significant | Multiple consumers inspect the same keys |

The historical comparison measured deferred and synchronous Narthex indexing. It does not establish a Parquet baseline.

## Method and validation

- Pinned base [9877c5e9](https://github.com/GreptimeTeam/greptimedb/tree/9877c5e9ccfec087329105d8db6c725638acf4b9). L0 edit 1017 declares 1,000,000 samples and 406,610 series. Read-back verification is pending.
- Use two warmups and seven interleaved timings per case. Measure samples alone for attribution.
- Feed identical sorted batches to fresh writers. Include finalization and all writes. Bulk includes memtable encoding and upload. Keep reads, verification, cleanup and profiling outside measured trials.
- Preserve exact sparse keys, sample keys on disk and synchronous publication. Check round trips and focused tests during development.
- Deferred until follow-up validation are broader workloads, compatibility and failure injection, full workspace checks, SQL replay and sustained ingestion.
