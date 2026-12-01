| Fixture | Rows | Control (ms) | Guarded (ms) | Output batches, control → guarded |
|---|---:|---:|---:|---:|
| Merge only, disjoint dense ranges | 3,200,000 | 572.63 | 128.23 | 3,180 → 30,730 |
| Merge only, interleaved dense ranges | 3,200,000 | 895.47 | 895.75 | 3,140 → 3,140 |
| Merge plus dedup | 3,194,880 | 677.17 | 185.21 | 3,170 → 30,720 |

All arms match their control's ordered row digests, including payload values and sequence numbers.
Times are medians across each arm's two isolated process runs, excluding the first timing in each run.

## Combining the merge optimizations

The first run-buffering implementation could probe on every row in the heavily interleaved fixture. After a failed probe, the new implementation checks again after advancing 16 rows in that batch. Each result below is a median across two processes, with the initial timed run in each process discarded.

| Timestamp layout | Whole batches and run buffering (ms) | Same features with probe backoff (ms) |
|---|---:|---:|
| Disjoint dense ranges | 79.94 | 82.46 |
| Heavily interleaved ranges | 1,068.65 | 908.59 |

Prepared scans share encoded key buffers between sources. The key comparison optimization checks slice identity before comparing bytes. The comparison below uses probe backoff and both merge optimizations in both arms.

| Timestamp layout | Byte comparison (ms) | Shared-buffer identity check (ms) |
|---|---:|---:|
| Disjoint dense ranges | 81.25 | 77.45 |
| Heavily interleaved ranges | 905.42 | 513.72 |

Each operator benchmark merged 3.2 million input rows. Row counts, output batch counts, and ordered row digests were identical between the shared-buffer and byte-comparison arms. A separate lexicographic check covered 18,252 comparisons, including slices that share a starting address but have different lengths.

[Probe backoff](https://github.com/evenyag/greptimedb/commit/5e69095) · [Shared-key comparison](https://github.com/evenyag/greptimedb/commit/fb338e1)
