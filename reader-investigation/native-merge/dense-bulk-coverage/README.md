# Dense raw merge coverage

An instrumented Mito-only scan collected counts from the existing raw merge with coalesced sample-cache ranges. Both tables used the retained mixed-layout constant-sequence fixture and matched the exact prior output digest.

| Table | Candidate rows | Merge decisions | Rows from disjoint runs | Bulk rows | Scalar rows |
|---|---:|---:|---:|---:|---:|
| 1036 | 3,194,880 | 127,904 | 2,422,648 | 3,096,808 | 98,072 |
| 1126 | 6,379,520 | 255,824 | 4,845,137 | 6,183,519 | 196,001 |

A decision selects about 25 rows on average. Bulk processing already covers 96.9% of candidates. The input count includes rows later removed by deduplication.

A separate optimized synthetic probe tested the existing ordering and operation checks against cache-resident blocks. Each pass cost about 0.4–0.5 ns per row. This measures the loops in isolation and does not include scheduling, merging, I/O, or Arrow assembly.

Reusing the runner-up between the whole-batch test and prefix lookup preserved exact outputs but slowed the two scan-and-merge medians from 194.27 to 201.13 ms and from 385.04 to 396.79 ms. The patch remains an experiment and is outside the tested server candidate.
