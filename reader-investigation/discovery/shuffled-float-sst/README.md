# Byte-shuffled floats on two complete L1 SSTs

Experiment commits c311335 and e180d63. Two independent rewrite passes per layout in opposite order, with five timed scans per rewrite. Both arms use sequence overrides and enable the existing linear encoding. The size includes all sample artifacts. Writer time includes writes and finish, and excludes source reads and conversion. The scan includes open and projects all columns. No saved fixture was modified.

| Rows | XOR size MB | Shuffle size MB | XOR writer ms | Shuffle writer ms | XOR scan ms | Shuffle scan ms |
|---|---:|---:|---:|---:|---:|---:|
| 10,000,000 | 253.46 | 250.09 | 2079.02 | 2002.31 | 1657.55 | 1583.92 |
| 12,000,000 | 258.53 | 254.15 | 2453.64 | 2147.24 | 1706.63 | 1596.05 |

Output digests matched for all four rewrites of each SST. The shuffle counter confirmed that the candidate used the intended encoding.
