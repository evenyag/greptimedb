# Broad-scan hot functions

Inclusive shares from the verified buffered-run build's warm HTTP flamegraphs.
The rows are individual named functions and can overlap. The scan-stage wall
timers are separate and accumulate across scan tasks.

| Function | Q05 | Q11 |
|---|---:|---:|
| Zstd decompression stream | 9.09% | 8.52% |
| Null-free float decode | 4.54% | 4.25% |
| Number decode | 2.75% | 2.70% |
| Flat merge BatchBuilder::build_record_batch | 4.92% | 5.24% |
| Sample-to-flat adaptation | 2.41% | 2.76% |
| Visibility filtering | 1.65% | 2.04% |

Use retained dense SSTs to reproduce decode and adaptation costs before
changing layout. To evaluate merge changes, measure Arrow batch assembly and
dedup separately, and verify output fragment counts and HTTP latency. The
whole-batch experiment showed that saving merge work can shift CPU into the
downstream scan conversion path.

## Contiguous merge-run assembly probe

The merge currently expands every accepted run into row index tuples, then
feeds those tuples to Arrow interleave. An optimized local probe assembled
one nullable Float64 column from 40 ordered runs of 104 rows each. Exact
Arrow array data matched, including nulls. The median of three trials was
14.36 µs for row interleave and 4.93 µs for appending one contiguous range
per run with Arrow's checked MutableArrayData API. This probe excludes
keys, other columns, dedup, and downstream processing. The next candidate
would retain runs through batch assembly while preserving the existing
output batch size and generic fallback.

Preparing Arrow ArrayData views on every candidate call changes the median
to 9.54 µs versus 14.13 µs for row interleave, a 32% reduction for this
column. The arrays still match exactly. The earlier 4.93 µs result reuses
the prepared views.

With null-free Float64 and Arrow input setup included, row interleave took
5.00 µs and contiguous appends took 7.50 µs. The exact output still matched.
The nullable-column gain does not generalize to this dense case. A full
batch candidate should preserve the fast null-free route and account for
the cost of creating or retaining Arrow views.
