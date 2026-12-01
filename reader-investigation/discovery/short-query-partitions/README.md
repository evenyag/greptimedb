# One versus four query partitions on the verified Narthex nightly

Both arms use `4547b2a`, the same mixed-layout constant-sequence SSTs, and identical benchmark flags. Only `query.parallelism` changes. All 12 preflight query output digests matched. The timing comparison covers three queries with both arm orders and 20 warm samples per arm.

| Query | Warm mean with four partitions | Warm mean with one partition |
|---|---:|---:|
| Q06 | 10.62 ms | 12.40 ms |
| Q07 | 11.21 ms | 14.64 ms |
| Q11 | 191.05 ms | 245.44 ms |

Four partitions remain the setting for the final coalescing comparison.
