# Bulk-copy contiguous Put runs into raw merge output

Both arms use Arrow's primitive builder, direct dense input, raw output,
shared exact key selection, and a common 512 MiB scan and merge pool. This
test uses the original-sequence SSTs and disables offset map reuse. The
candidate copies matching timestamp and value slices when the winner tree
yields a run with distinct timestamps, no deletes, and no null values. It
retains output chunk sizes and series completion. Each median uses ten
optimized, single-worker timed scans. Exact output digests match.

| Metric table | Rows | Control median (ms) | Candidate median (ms) | Change |
|---|---:|---:|---:|---:|
| 1036 | 3,184,640 | 258.43 | 243.20 | -5.9% |
| 1126 | 6,359,040 | 514.24 | 490.70 | -4.6% |

The probe also executes the chunk-boundary regression test on a 20-row
contiguous Put run and the mixed dense and dictionary input test covering
tombstones and series finality. Both pass in both arms.

[Server candidate](https://github.com/evenyag/greptimedb/commit/05628be)
includes bulk output and the primitive builder. Its parent contains neither
the read-ahead map optimization nor any additional result cache.
