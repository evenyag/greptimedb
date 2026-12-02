# Merge scheduling for six strictly disjoint inputs

The optimized probe compares the production MergeAlgo winner tree and cold
heap with a linear scan of at most eight ready heads. It uses the retained
block shapes and series cardinalities. Keys are synthetic integer ordinals,
and the timestamp intervals are strictly disjoint. Both arms emitted the
same complete block order.

| Table | Blocks | Production scheduler | Linear heads | Difference |
|---|---:|---:|---:|---:|
| 1036 | 30,720 | 1.243 ms | 0.465 ms | 0.778 ms |
| 1126 | 61,440 | 2.499 ms | 0.930 ms | 1.569 ms |

Medians of 11 alternating optimized trials. The probe excludes exact key
comparisons, async iteration, decoding, output copies and overlapping rows.
Production uses the general scheduler and handles overlaps, tie breaking
and deletes. The scheduling-only savings in this fixture-shaped probe are
too small to justify replacing it without broader evidence.
