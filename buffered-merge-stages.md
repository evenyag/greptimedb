| Query | Row-path calls before → after | Whole batches before → after | Source fetch + init (ms) | Merge work (ms) | Dedup (ms) |
|---|---:|---:|---:|---:|---:|
| Q05 | 2,581,064 → 56,230 | 5,165 → 5,165 | 819.46 → 813.42 | 521.56 → 191.82 | 141.41 → 139.58 |
| Q06 | 11,624 → 262 | 77 → 77 | 20.85 → 22.66 | 2.36 → 0.94 | 0.70 → 0.67 |
| Q09 | 376,752 → 8,228 | 878 → 878 | 213.82 → 238.09 | 80.68 → 29.67 | 20.24 → 20.68 |
| Q10 | 2,374,456 → 50,036 | 95 → 95 | 516.61 → 511.01 | 431.21 → 135.02 | 80.67 → 79.01 |
| Q11 | 2,579,552 → 56,200 | 5,180 → 5,180 | 803.74 → 812.57 | 530.40 → 190.68 | 141.17 → 143.51 |

Warm results are from the third request in each process and accumulate over scan tasks.
The indexed buffered arm uses a newer binary. Its row-path calls include ordered runs.
