# Narthex flush review

**Two drafts are open.** The series changes cut pre-encoded disk flush time from 2,099 to 294 ms, an 86.0% reduction. PR 3 saves another 36.7% of total disk writer time through faster encoding, but the pre-encoded flush median rose 3.6%. The block preparation experiment is running.

[Original experiment log](NARTHEX_FLUSH_TRACKER.md) · [Base `9877c5e9c`](https://github.com/GreptimeTeam/greptimedb/tree/9877c5e9c)

| Review | Change | Branch | Status |
|---|---|---|---|
| [PR 1](https://github.com/GreptimeTeam/greptimedb/pull/11191) | Build dictionaries while traversing sparse labels | [narthex-series-builder](https://github.com/evenyag/greptimedb/tree/perf/narthex-series-builder) | Draft |
| [PR 2](https://github.com/GreptimeTeam/greptimedb/pull/11192) | Reuse validated label positions and dictionary codes | [narthex-series-cache](https://github.com/evenyag/greptimedb/tree/perf/narthex-series-cache) | Draft |
| PR 3 | Use existing IPC pages for short series and share key buffers | [narthex-bulk-ipc](https://github.com/evenyag/greptimedb/tree/perf/narthex-bulk-ipc) | Separate review |


## Complete writer

Median wall milliseconds. Both paths include the samples and series files. Bulk starts with sorted rows and includes memtable encoding. Each percentage compares to the previous row. A negative reduction means a slowdown.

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

The IPC layout adds 12% to the bulk samples file on this short-series workload. Test selective reads, long series and sustained memory pressure before merging PR 3.

## Moving index work out of flush

Staging a complete index in a memory store is a timing experiment. It bypasses the production cache and retry machinery. The separate block experiment prepares compressed blocks while encoding compaction output after deduplication. Flush still owns file IDs, pages, catalog, cleanup and publication. A changed tag mapping falls back to re-reading exact keys.

| Disk path | Encode | Stage separately | Flush | Total | Total CPU | Held MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PR 2 | 568.4 | — | 293.5 | 862.3 | 830.9 | 347.8 |
| PR 2 staged | 567.0 | 229.7 | 59.9 | 861.5 | 827.1 | 351.5 |
| PR 3 | 241.1 | — | 304.1 | 545.4 | 504.8 | 325.6 |
| PR 3 staged | 241.9 | 231.0 | 65.2 | 539.6 | 501.5 | 329.3 |

Staged memory includes the serialized index payload. Preparing blocks includes index computation in the encode column. The rows describe the same sorted input and exclude work to sort or merge parts. No extra worker was added.

## Reproduction and validation

- AMD EPYC 7T83, 8 vCPUs, Linux, Rust 1.98.1 release. Replay the same 1,000,000 sorted observations and 406,610 exact series in 8,192-row Arrow batches. Auxiliary indexes are off.
- Rotate cases and discard two warmups. Report seven trials per writer and five per scan. In-memory uploads can share immutable bytes. Disk uses fresh destinations on buffered ext4. There is no remote object store latency in these figures.
- `bench_narthex_flush` runs with `FLUSH_CASES=Flat,Both,BulkFlat,BulkBoth,Prepared`. Set `FLUSH_DISK=1` with a disk-backed `TMPDIR` for disk. Use `FLUSH_CASES=BulkBoth FLUSH_SCAN=1 FLUSH_RUNS=7` for resident reads. `FLUSH_EXPORT` writes the first outputs outside timing. The old reader uses those outputs with `FLUSH_RUNS=0`.
- The current reader compares sample values, timestamps, sequences, operations and exact keys and counts. The original reader opens both files and verifies the exact keys and row counts. This checks persisted files. Live mixed-version clusters remain untested.
- Formatting and Clippy with warnings denied passed for both review branches on the affected crates. The dependency check reported an unrelated redundant ignore in common-query. The release suites passed 3,227 mito2 tests on the PR 1 writer, 3,228 on the PR 2 writer and 67 codec tests on PR 2.

| Case | Benchmark commit | Old reader | Focused tests |
| --- | ---: | ---: | ---: |
| Original | `1fb2b5365` | Passed | 246 |
| PR 1 | `2233e2cec` | Passed | 247 |
| PR 2 | `a5729d0ff` | Passed | 248 |
| PR 3 | `a3aeedcfc` | Passed | 251 |
