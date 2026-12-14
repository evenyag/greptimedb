# Narthex flush review and experiments

[Writer benchmark history](NARTHEX_FLUSH_TRACKER.md) · Pinned base `9877c5e9c` · Status in progress

## Review plan

| Stage | Scope | Evidence to collect | State |
|---|---|---|---|
| PR 1 | Visit sparse labels and build dictionaries directly | Original and optimized writers, correctness | 892 ms streaming, 1,280 ms bulk in memory |
| PR 2 | Reuse label positions, validated IDs and dictionary codes | Measure the exact stack without IPC | Pending |
| PR 3 | Choose IPC for short series and share dense key buffers | Compare complete writer, pre-encoded flush, resident reads, memory and file sizes | Pending |
| Follow-up | Prepare series indexes before flush | Measure added foreground or compaction cost, saved flush time and retained bytes | Pending |

Prepare three local branches based on one another. Keep the external fixture and profiling dependencies on benchmark branches. Review PR 3 separately given its 12% larger bulk samples file. Keep the original development branch intact.

## Measurement plan

- Use the same 1M-row L0, rotate case order, discard two warmups and report the median and range of seven trials per case. Use both an in-memory object store and local buffered disk.
- Record elapsed and process CPU time separately. Split bulk encoding, sample upload and synchronous series creation. The production write-batch timer stops before series creation. Include both operations in flush time.
- Check full read-back and old-reader compatibility. Compare resident scans and retained bytes for the same encoded input.
- Trace when compaction creates or skips encoded parts. Test an early build without publishing anything before flush. Count all work, including any extra copies. Check eviction, replacement, retry, schema evolution and cancellation before proposing a production change.
- Keep portable changes that improve the targeted path by at least 10%. Report shifted work separately from actual CPU and wall time savings. Avoid extra workers and fixture-specific shortcuts.
