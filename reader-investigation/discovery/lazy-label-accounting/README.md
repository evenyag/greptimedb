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
