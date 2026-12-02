# Lazy accounting for batch-backed labels

In the server profiles the descendant that creates owned strings for
SeriesLabels::tags ran under NativeChunk::bytes on Q09 and under
raw_chunk_slice_bytes on Q10 and Q11. Both callers only need the byte charge.
The candidate scans borrowed Arrow strings and preserves the old per-label
accounting, including empty strings and excluding absent labels.

An optimized probe ran 24 alternating trials over 4,096 fresh row views
per case. The Arrow batches use synthetic values and controlled nulls.
Row-view construction and teardown are outside the timer. Ownership is never
requested for any purpose other than sizing in this probe.

| Sizing calls per row | 6 labels | 12 labels | 18 labels |
|---|---:|---:|---:|
| One | 284 → 37 ns | 512 → 73 ns | 834 → 106 ns |
| Two | 303 → 75 ns | 638 → 145 ns | 870 → 213 ns |
| Four | 326 → 148 ns | 577 → 288 ns | 1036 → 427 ns |

The measured byte totals matched for every row, before and after eagerly
materializing labels. The five extracted production label tests passed with
the existing optimized Arrow libraries. The separate Cargo test triggered a
different feature graph and was stopped as disk headroom fell. An integrated
nightly build and server timings are pending.

## Nightly replay

The candidate at 0e10fb4 matched all 12 exact result digests. The four
profiled queries ran in two orders with 20 warm and two fresh-process
first requests each. All result and decoded float caches were disabled.

The warm geometric mean across the four queries was 1.006× control.
Q10 improved 2.1%, Q09 and Q11 were 1.3% and 1.1% slower, and Q07 moved
in opposite directions across the two run orders. For Q11 the sampled
owned-tag materialization fell from 8.11 to 3.06 CPU ms per request, but
borrowed sizing used 3.70 CPU ms. Total CPU and request latency did not
improve overall. Keep the previous verified server as the performance
reference and evaluate the steady-rate kernel independently.

See [latency results](lazy-label-server-summary.md) and
[CPU attribution](lazy-label-server-cpu.md).
