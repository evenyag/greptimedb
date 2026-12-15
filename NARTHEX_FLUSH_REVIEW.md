# Narthex flush review

[Original experiment log](NARTHEX_FLUSH_TRACKER.md) · [Base `9877c5e9c`](https://github.com/GreptimeTeam/greptimedb/tree/9877c5e9c)

| Review | Change | Branch | Status |
|---|---|---|---|
| [PR 1](https://github.com/GreptimeTeam/greptimedb/pull/11191) | Build dictionaries while traversing sparse labels | [996aa7794](https://github.com/GreptimeTeam/greptimedb/commit/996aa77945a804dfb857ad6beec828820ef327fc) | Merged |
| [PR 2](https://github.com/GreptimeTeam/greptimedb/pull/11192) | Reuse validated label positions and dictionary codes | [narthex-series-cache](https://github.com/evenyag/greptimedb/tree/perf/narthex-series-cache) | Draft |
| PR 3 | Use existing IPC pages for short series and share key buffers | [narthex-bulk-ipc](https://github.com/evenyag/greptimedb/tree/perf/narthex-bulk-ipc) | Separate review |

**PR 2 is ready for a separate review.** [Its diff](https://github.com/GreptimeTeam/greptimedb/pull/11192/files) now contains only the cache and projection changes with their tests. The cache starts with one slot, delays growth until at least 64 non-null occurrences and recomputes the insertion slot after growth.

PR 3 cuts complete disk writer time another 36.7%, but flush of an already encoded part takes 3.6% longer. Keep it separate. Preparing series blocks during compaction cuts the remaining flush time by 74.6% with a 3.1% total improvement. It remains an [experiment](https://github.com/evenyag/greptimedb/tree/perf/narthex-prepared-series).

## PR 2 after the PR 1 merge

Compared `main` at `2fdf575f4` with `fbfcde2ae` using the same release writer harness and 1M-row fixture. Seven measured trials per case followed two warmups on an 8-vCPU AMD EPYC 7T83. Negative reductions mean a slowdown.

| Path | Sink | Main ms | PR 2 ms | Wall reduction | Peak RSS MiB, main → PR 2 |
|---|---|---:|---:|---:|---:|
| Streaming | Memory | 868.3 | 459.7 | 47.1% | 567 → 403 |
| Bulk encoding | Memory | 523.2 | 568.2 | -8.6% | — |
| Bulk flush alone | Memory | 651.3 | 231.7 | 64.4% | — |
| Bulk total | Memory | 1,174.5 | 801.1 | 31.8% | 759 → 646 |
| Streaming | Local disk | 934.6 | 518.1 | 44.6% | 535 → 601 |
| Bulk encoding | Local disk | 547.4 | 553.6 | -1.1% | — |
| Bulk flush alone | Local disk | 712.4 | 298.7 | 58.1% | — |
| Bulk total | Local disk | 1,261.2 | 852.3 | 32.4% | 760 → 829 |

Bulk stage medians are independent. The process RSS measurements cover complete cases only. Disk runs showed higher peak RSS, and memory runs showed lower peak RSS. Sample and series file sizes matched across revisions for each path.

The old reader verified both outputs. The release library suites passed 3,266 mito2 and 72 mito-codec tests. Formatting and targeted Clippy passed. The dependency check flagged the existing redundant ignore in common-query.

## Original stack measurements

The following comparisons preserve the pre-merge revisions and their matched baselines.

### Complete writer

Median wall milliseconds. Both paths include the samples and series files. Bulk starts with sorted rows and includes memtable encoding. Each percentage compares to the previous row. These runs use a common harness that holds the encoded part until after the timer stops. The original experiment log used separate runs that included releasing the part.

| Revision | Memory stream | Reduction | Memory bulk | Reduction | Disk stream | Disk bulk |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 2,253.1 | — | 2,512.9 | — | 2,377.7 | 2,670.4 |
| [PR 1](https://github.com/GreptimeTeam/greptimedb/pull/11191) | 893.5 | 60.3% | 1,252.7 | 50.1% | 965.8 | 1,317.1 |
| [PR 2](https://github.com/GreptimeTeam/greptimedb/pull/11192) | 444.2 | 50.3% | 783.2 | 37.5% | 512.6 | 862.3 |
| PR 3 | 438.1 | 1.4% | 468.3 | 40.2% | 511.3 | 545.4 |
| Flat Parquet (PR 3 run) | 320.2 | — | 363.6 | — | 340.0 | 377.7 |

## Flush of pre-encoded parts

The production `write_batch` metric stops after `put_narthex_part`. The harness also times `write_bulk_series` and finalization. Flush here excludes encoding, scheduling, WAL, manifest commit and cleanup. Times are milliseconds. Stage medians are independent.

| Revision | Memory flush | Disk encode | Disk upload | Disk series | Disk flush | Disk range | Disk flush CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 1,940.1 | 565.9 | 52.2 | 2,047.3 | 2,099.0 | 2070.0–2121.5 | 2,068.7 |
| PR 1 | 675.1 | 570.3 | 50.4 | 696.2 | 745.9 | 740.1–768.0 | 715.9 |
| PR 2 | 230.7 | 568.4 | 51.8 | 242.0 | 293.5 | 291.9–299.9 | 262.2 |
| PR 3 | 227.3 | 241.1 | 58.4 | 244.3 | 304.1 | 298.8–1116.0 | 263.0 |
| Flat Parquet | 0.044 | 343.4 | 17.9 | — | 17.9 | 17.0–278.6 | 3.7 |

## PR 3 evidence

Resident reads decode all fields into Arrow batches from the retained memtable part after timing ends. The scan verifies the row count and excludes query planning, filtering and downstream execution. Retained bytes come from the encoded part’s memory accounting. They can include shared buffers.

| Revision | Resident scan ms | Batches | Held MiB | Samples MiB | Series MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| PR 2 | 757.0 | 406,610 | 347.8 | 32.79 | 3.74 |
| PR 3 | 31.1 | 977 | 325.6 | 36.71 | 3.74 |

PR 3 drops full resident scan time by 95.9% and accounted memory by 6.4%. The IPC layout adds 12% to the bulk samples file on this short-series workload. Test selective reads, long series and sustained memory pressure before merging PR 3.

## Moving index work out of flush

Staging a complete index in a memory store is a timing experiment. It bypasses the production cache and retry machinery. The separate block experiment prepares compressed blocks while encoding compaction output after deduplication. Flush still owns file IDs, pages, catalog, cleanup and publication. A changed tag mapping falls back to re-reading exact keys.

The following comparison uses the same binary and input with three preparation strategies. The 21 disk trials per case pool three runs. All outliers are included.

| Strategy | Encode ms | Stage ms | Disk flush ms | Flush CPU ms | Total ms | Total CPU ms | Held MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| Build at flush | 240.3 | — | 303.0 | 265.3 | 545.5 | 505.8 | 325.6 |
| Stage entire index | 240.1 | 232.3 | 64.3 | 28.5 | 538.9 | 500.4 | 329.3 |
| Prepare blocks with samples | 448.3 | — | 76.8 | 40.0 | 528.8 | 487.4 | 330.0 |
| Flat Parquet | 338.7 | — | 18.7 | 3.9 | 357.5 | 342.6 | — |

- **Latency** · The three disk flush medians for prepared blocks were 97.9, 76.5 and 76.8 ms. The first run had outliers across all strategies. In memory, flush fell from 227.4 to 5.2 ms and total time fell from 465.7 to 447.8 ms.
- **Cost** · Preparing blocks adds about 208 ms of encoding and 4.4 MiB per part. Staging memory includes the extra serialized payload. Neither approach clears 10% on total writer time. The main benefit is shifting CPU work away from flush.
- **Scope** · The prototype builds blocks on newly encoded compaction outputs, after merge and deduplication. It consumes finalized IPC runs per batch and grouped runs at part completion. It adds no workers. No extra pass runs when the compactor picks no groups. Foreground writes stay unchanged.

### Sustained ingestion with o11ybench

**[Sustained ingestion results](NARTHEX_INGESTION.md)** · Six 100M-sample o11ybench runs completed. Defaults produced no encoded parts. At an eight-part threshold, early preparation cut encoded-part flush time by 80.8% and aggregate data flush time by 3.1%. Ingestion took 0.58% longer and p95 rose 2.87%. Keep preparation experimental and retain the default threshold.

## Reproduction and validation

[Download trial timings](NARTHEX_FLUSH_TRIALS.csv) · [Benchmark source](https://github.com/evenyag/greptimedb/blob/bench/narthex-review-early/src/mito2/src/sst/narthex/flush_bench.rs)

The external L0 fixture is required. On a benchmark revision, set `FLUSH_FIXTURE` to the directory containing `current/` and run the ignored test.

```sh
cargo test --release -p mito2 --lib bench_narthex_flush -- --ignored --nocapture
```

- AMD EPYC 7T83, 8 vCPUs, Linux, Rust 1.98.1 release. Replay the same 1,000,000 sorted observations and 406,610 exact series in 8,192-row Arrow batches. Auxiliary indexes are off.
- Rotate cases and discard two warmups. Report seven timed trials per writer run and five per scan. In-memory uploads can share immutable bytes. Disk uses fresh destinations on buffered ext4. There is no remote object store latency in these figures.
- `bench_narthex_flush` runs with `FLUSH_CASES=Flat,Both,BulkFlat,BulkBoth,Prepared`. For the block experiment use `FLUSH_CASES=BulkFlat,BulkBoth,Prepared,Fused`. Set `FLUSH_DISK=1` with a disk-backed `TMPDIR` for disk. Use `FLUSH_CASES=BulkBoth FLUSH_SCAN=1 FLUSH_RUNS=7` for resident reads. `FLUSH_EXPORT` writes the first outputs outside timing. The old reader uses those outputs with `FLUSH_RUNS=0`.
- The prepared-block test publishes twice under fresh IDs, checks both sample layouts and rejects reuse after tag reordering. The current reader compares sample values, timestamps, sequences, operations and exact keys and counts. The original reader opens both files and verifies the exact keys and row counts. This checks persisted files. Live mixed-version clusters remain untested.
- Formatting and Clippy with warnings denied passed for both review branches on the affected crates. The dependency check reported an unrelated redundant ignore in common-query. The release suites passed 3,227 mito2 tests on the PR 1 writer, 3,228 on the PR 2 writer and 67 codec tests on PR 2. The cache collision and block invalidation test added after timing PR 2 passed on the PR 3 branch. Full workspace and SQL checks were deferred.

| Case | Benchmark commit | Old reader | Focused tests |
| --- | ---: | ---: | ---: |
| Original | [`1fb2b5365`](https://github.com/evenyag/greptimedb/tree/1fb2b5365186998d2d93562ff3548531c7fd25bc) | Passed | 246 |
| PR 1 | [`2233e2cec`](https://github.com/evenyag/greptimedb/tree/2233e2cec52021c43049e0df89a21cf077bac37e) | Passed | 247 |
| PR 2 | [`a5729d0ff`](https://github.com/evenyag/greptimedb/tree/a5729d0ff5e51869861af0e76275225287b88d3a) | Passed | 248 |
| PR 3 | [`a3aeedcfc`](https://github.com/evenyag/greptimedb/tree/a3aeedcfc715a0787c9952960de65908c0d37859) | Passed | 251 |
| Prepare blocks | [`cb736bd16`](https://github.com/evenyag/greptimedb/tree/cb736bd16410f9ec74702783f0d855d81c6eddde) | Passed | 252 |
