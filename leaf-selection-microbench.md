# Dense metadata leaf selection

The optimized reader scanned the same retained dense SST with matching table and series ID selections. The scan returned the same row counts in both arms.

| Selected IDs | Output rows | Control (ms) | Selection once per leaf (ms) |
|---|---:|---:|---:|
| 32 | 5,408 | 0.812 | 0.520 |
| 768 | 129,792 | 11.530 | 7.572 |
| 5,120 | 865,280 | 71.052 | 47.153 |
| Table only | 865,280 | 71.078 | 47.858 |

Each arm ran in two fresh processes. Each process timed ten warm reads after two warmups.

The new coarse selector matched the earlier implementation across 60,000 differential cases with duplicate IDs and table and time bounds. The full server replay checks query output digests.

[Leaf selection commit](https://github.com/evenyag/greptimedb/commit/7a6675d)
