# Narthex flush review and experiments

[Writer benchmark history](NARTHEX_FLUSH_TRACKER.md) · Pinned base `9877c5e9c` · Status in progress

## Review plan

| Stage | Scope | Evidence to collect | State |
|---|---|---|---|
| PR 1 | Visit sparse labels and build dictionaries directly | Original and optimized writers, correctness | 892 ms streaming, 1,280 ms bulk in memory |
| PR 2 | Reuse label positions, validated IDs and dictionary codes | Measure the exact stack without IPC | 444 ms streaming, 783 ms bulk in memory |
| PR 3 | Choose IPC for short series and share dense key buffers | Compare complete writer, pre-encoded flush, resident reads, memory and file sizes | Pending |
| Follow-up | Prepare series indexes before flush | Measure added foreground or compaction cost, saved flush time and retained bytes | Pending |

The [builder](https://github.com/evenyag/greptimedb/tree/perf/narthex-series-builder), [cache](https://github.com/evenyag/greptimedb/tree/perf/narthex-series-cache) and [bulk IPC](https://github.com/evenyag/greptimedb/tree/perf/narthex-bulk-ipc) branches are on GitHub. The fixture and profiling dependencies stay outside the PRs. Review PR 3 separately given its 12% larger bulk samples file. Keep the original development branch intact.

## Measurement plan

- Use the same 1M-row L0, rotate case order, discard two warmups and report the median and range of seven trials per case. Use both an in-memory object store and local buffered disk.
- Record elapsed and process CPU time separately. Split bulk encoding, sample upload and synchronous series creation. The production write-batch timer stops before series creation. Include both operations in flush time.
- Check full read-back and old-reader compatibility. Compare resident scans and retained bytes for the same encoded input.
- Trace when compaction creates or skips encoded parts. Test an early build without publishing anything before flush. Count all work, including any extra copies. Check eviction, replacement, retry, schema evolution and cancellation before proposing a production change.
- Keep portable changes that improve the targeted path by at least 10%. Report shifted work separately from actual CPU and wall time savings. Avoid extra workers and fixture-specific shortcuts.

## PR 2 measurements

PR 2 includes PR 1 and excludes IPC. All timings below are median wall milliseconds from seven measured runs in memory. Each column has its own median.

| Path | Encode samples | Prepare index | Flush | Complete writer |
|---|---:|---:|---:|---:|
| Flat Parquet | 351 | — | 0.045 | 351 |
| PR 2 | 553 | — | 231 | 783 |
| PR 2 with index staged in memory | 549 | 228 | 0.033 | 779 |

Of the 231 ms spent flushing a pre-encoded Narthex part, sample upload took 0.059 ms. The rest went to the synchronous series writer. Preparing the index in advance moved almost all that work out of flush while changing total writer time by less than 1%. The in-memory store can share immutable bytes, so the absolute upload time does not predict disk or remote latency.

The second experiment keeps compressed index blocks with the encoded part. Compaction owns the final, deduplicated key runs. Flush still assigns a fresh generation and writes the page tree and catalog. Changed tag schemas fall back to the original builder. This is separate from the three review branches.


### Local disk

| Path | Sample encoding | Prepare index | Upload samples | Series work at flush | Flush | Total | CPU at flush |
|---|---:|---:|---:|---:|---:|---:|---:|
| Flat | 351 | — | 17.1 | — | 17.1 | 369 | 3.8 |
| PR 2 | 568 | — | 51.8 | 242.0 | 293.5 | 862 | 262.2 |
| PR 2 staged | 567 | 230 | 52.7 | 7.9 | 59.9 | 861 | 28.9 |

Staging cut local flush wall time 79.6% while changing total time by less than 1%. This measures a change in timing of the work. It excludes WAL, scheduling and the manifest commit.

The baseline reader at `9877c5e9c` opened both files and verified all 406,610 exact series and counts for the streaming, encoded and staged PR 2 outputs. The PR 1 and PR 2 release binaries passed 3,227 and 3,228 mito2 tests respectively. A resident PR 2 scan decoded 406,610 batches in 757 ms and the encoded part reported 347.8 MiB held.
