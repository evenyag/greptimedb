| Query | merge-disjoint-indexed-storage-fast | merge-disjoint-indexed-storage-decoded-cache |
|---|---:|---:|
| Q05 | 611.41 / 511.84 | 609.50 / 439.01 |
| Q09 | 193.66 / 114.97 | 188.16 / 112.99 |
| Q11 | 577.81 / 487.67 | 603.84 / 415.62 |

Cells list first-pass and warm-rotation mean milliseconds. The server stays up across queries.

| Arm | Warm cache hits | Warm cache misses |
|---|---:|---:|
| merge-disjoint-indexed-storage-fast | 0 | 0 |
| merge-disjoint-indexed-storage-decoded-cache | 264,192 | 0 |

| Arm | CPU ms per warm rotation | Anonymous MiB added | Peak cgroup MiB |
|---|---:|---:|---:|
| merge-disjoint-indexed-storage-fast | 3683.69 | +256.9 | 428.0 |
| merge-disjoint-indexed-storage-decoded-cache | 3133.23 | +379.8 | 487.1 |
