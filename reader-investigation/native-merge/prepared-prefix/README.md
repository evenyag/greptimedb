# Prepared prefix merge

The prototype is enabled by MITO_BENCH_PREPARED_PREFIX_MERGE for prepared single-field raw scans. It emits ordered Arrow slices, retaining the standard last-row merger for tombstones, conflicting equal-sequence ties, unsupported input, and exhausted memory budgets. When it falls back for the rest of a stream, it releases each retained reservation as its buffered batch is consumed.

Both arms read the same ten physical SSTs. The control uses the normal IPC page reader and generic flat merge. The candidate requests per-series input and uses the prepared prefix merge. The single-worker timer includes reader opens, sample reading and decoding, merge, and conversion to raw chunks. The probes scan each entire metric table without the dashboard label filters. Exact row digests match and separate checks cover ties, tombstones, and memory-triggered fallback. The “fallback groups” field in these probe logs is a placeholder and is not a measured counter.

| Metric | Rows | Standard path | Prefix merge | Change |
|---|---:|---:|---:|---:|
| Q05 metric | 3,184,640 | 480.80 ms | 387.14 ms | -19.5% |
| Q11 metric | 6,359,040 | 960.84 ms | 771.21 ms | -19.7% |

The complete GreptimeDB query replay awaits a nightly standalone build of commit 1e96a61. The replay script uses the same recoded fixture and binary for both arms, verifies all 12 output digests, then times both execution orders.
