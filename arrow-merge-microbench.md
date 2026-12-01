| Fixture | Rows | Control (ms) | Guarded (ms) | Output batches, control → guarded |
|---|---:|---:|---:|---:|
| Merge only, disjoint dense ranges | 3,200,000 | 572.63 | 128.23 | 3,180 → 30,730 |
| Merge only, interleaved dense ranges | 3,200,000 | 895.47 | 895.75 | 3,140 → 3,140 |
| Merge plus dedup | 3,194,880 | 677.17 | 185.21 | 3,170 → 30,720 |

All arms match their control's ordered row digests, including payload values and sequence numbers.
Times are medians across each arm's two isolated process runs, excluding the first timing in each run.
