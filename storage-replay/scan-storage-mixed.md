| Query | merge-disjoint-indexed-storage-fast | merge-disjoint-indexed-storage-decoded-cache |
|---|---:|---:|
| Q05 | 579.12 / 509.14 | 611.27 / 431.18 |
| Q09 | 187.36 / 112.33 | 201.37 / 107.42 |
| Q11 | 565.17 / 481.93 | 613.40 / 414.87 |

Cells list first-pass and warm-rotation mean milliseconds. The server stays up across queries.

| Arm | Warm cache hits | Warm cache misses |
|---|---:|---:|
| merge-disjoint-indexed-storage-fast | 0 | 0 |
| merge-disjoint-indexed-storage-decoded-cache | 264,192 | 0 |
