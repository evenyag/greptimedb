# First and warm storage stages on the dense-sum build

One request per row with a fresh server in each case. Warm observations
follow three warmups on that server. The filesystem cache stayed in
place. Timings are in ms. Storage timers sum across workers and stages can
overlap. This is diagnostic instrumentation, so use the paired latency
replay for overall comparisons.

| Query | Subtimers | Request | Wall | Prepare | Metadata | Payload fetch | Decode | Timestamp | Float | Adapt | Payload reads | Cache misses | Scalar blocks |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Q10 | Off | First | 180.62 | 23.59 | 99.63 | 161.83 | 24.94 | — | — | 0.04 | 125 | 180 | 23040 |
| Q10 | Off | Warm | 108.01 | 11.00 | 1.75 | 7.10 | 23.47 | — | — | 0.04 | 13 | 0 | 23040 |
| Q10 | On | First | 149.11 | 20.19 | 75.45 | 55.18 | 33.58 | 8.15 | 5.84 | 0.05 | 125 | 177 | 23040 |
| Q10 | On | Warm | 110.62 | 13.39 | 1.95 | 6.59 | 30.65 | 5.07 | 6.11 | 0.04 | 13 | 0 | 23040 |
| Q11 | Off | First | 217.59 | 36.84 | 181.67 | 164.88 | 32.16 | — | — | 0.05 | 294 | 513 | 30720 |
| Q11 | Off | Warm | 144.98 | 21.72 | 1.99 | 12.76 | 30.34 | — | — | 0.05 | 4 | 0 | 30720 |
| Q11 | On | First | 221.57 | 33.66 | 169.27 | 148.36 | 39.95 | 6.39 | 7.83 | 0.06 | 294 | 513 | 30720 |
| Q11 | On | Warm | 149.79 | 21.75 | 1.99 | 15.18 | 50.17 | 9.20 | 12.09 | 0.05 | 4 | 0 | 30720 |

The warm runs registered zero payload-cache misses, though a few
other payload reads remained. Without subtimers, warm metadata and
payload fetch were about 2 and 7–13 cumulative ms. The scalar-merge path
handled all selected dense blocks. Its adaptation timer covers very little
work, while the separate reader and raw-merge CPU profiles still show
substantial overhead. Stratify those 23–31 thousand blocks by preparation,
decode and merge before changing cache policy.
