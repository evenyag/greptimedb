# Earlier scan stages and index coverage


Each cell shows **cold / warm**, in milliseconds, on the earlier Narthex series-reader binary and mixed-layout database. Cold is the mean of three fresh-process requests for Q05, Q06, and Q09, and one fresh-process request for the other queries. The OS filesystem cache stayed in place. Warm is one instrumented request after three warmups. The final replay uses a newer binary and full index coverage.

| Query | HTTP latency | Series discovery | Sample metadata | Sample fetch | IPC range reads | Sample decode | Batch conversion |
|---|---:|---:|---:|---:|---:|---:|---:|
| Q01 | 49.68 / 6.55 | 13.33 / 1.07 | 21.40 / 0.27 | 11.80 / 0.16 | 2.73 / 0.30 | 0.14 / 0.10 | 0.04 / 0.02 |
| Q02 | 274.34 / 189.76 | 24.52 / 7.92 | 89.87 / 1.04 | 192.66 / 14.02 | 5.06 / 1.30 | 83.08 / 82.99 | 20.33 / 21.24 |
| Q03 | 474.07 / 371.50 | 45.28 / 21.88 | 114.25 / 1.54 | 373.17 / 35.04 | 6.96 / 1.20 | 123.03 / 117.43 | 45.67 / 44.01 |
| Q04 | 243.86 / 196.52 | 42.79 / 12.19 | 86.49 / 6.16 | 142.41 / 17.25 | 6.98 / 10.80 | 85.61 / 82.20 | 25.42 / 21.61 |
| Q05 | 846.21 / 763.82 | 59.62 / 42.64 | 138.32 / 2.11 | 470.03 / 68.22 | 1.35 / 3.86 | 396.17 / 390.65 | 94.46 / 88.60 |
| Q06 | 81.94 / 32.41 | 30.16 / 17.18 | 62.35 / 2.97 | 71.12 / 7.68 | 3.51 / 7.56 | 4.59 / 3.06 | 0.93 / 0.57 |
| Q07 | 183.95 / 25.04 | 76.61 / 17.11 | 340.77 / 6.40 | 555.01 / 18.83 | 22.12 / 22.06 | 4.69 / 3.50 | 0.89 / 0.69 |
| Q08 | 64.98 / 26.69 | 20.45 / 8.02 | 109.49 / 2.08 | 122.27 / 9.68 | 6.24 / 9.68 | 6.11 / 4.99 | 1.53 / 1.18 |
| Q09 | 312.89 / 197.26 | 138.56 / 86.88 | 277.52 / 8.11 | 431.32 / 18.41 | 8.12 / 36.82 | 51.02 / 42.86 | 15.23 / 11.54 |
| Q10 | 568.75 / 453.91 | 57.54 / 27.28 | 145.85 / 3.17 | 429.21 / 30.33 | 10.27 / 3.34 | 253.70 / 252.12 | 54.40 / 54.29 |
| Q11 | 1004.41 / 772.59 | 117.64 / 87.83 | 340.27 / 3.42 | 1,027.29 / 54.27 | 3.15 / 1.49 | 397.94 / 370.53 | 116.52 / 84.76 |
| Q12 | 74.12 / 11.53 | 16.75 / 2.47 | 56.17 / 0.79 | 96.60 / 0.97 | 6.22 / 0.94 | 1.32 / 1.00 | 0.42 / 0.27 |

Stage times accumulate across sources and partitions. IPC range reads and sample fetches can overlap, and the columns should not be summed.

- Cold sample fetch and metadata reads rise on most queries. Q07 was especially sensitive on its single first-request trial.
- Warm sample decode accounts for substantial work on Q02–Q05 and Q10–Q11. Series discovery remains prominent on Q06, Q07, and Q09. Q09 also spent 36.82 ms in IPC range reads on the isolated warm request.
- In a separate experiment on the earlier mixed-layout build, building the missing series indexes eliminated fallback key scans. Discovery fell from 18.31 to 6.90 ms on Q06 and from 100.57 to 32.56 ms on Q09.

#### First-request effect of complete series-index coverage

The same series-reader binary ran three fresh-process requests per query on each database copy with alternating arm order. The copies have the same live sample SSTs. Advancing the series-index watermark from 210.3M to 253.4M sequences covered all ten SSTs, including a 47.3M-row dense SST and four sparse SSTs missing from the original index.

| Query | First-request median, partial / full (ms) | Mean discovery, partial / full (ms) |
|---|---:|---:|
| Q06 | 78.54 / 57.54 | 35.49 / 7.55 |
| Q09 | 308.10 / 292.02 | 150.42 / 26.21 |

Fallback key scans disappeared with full coverage. Q09 still fetched about 90 MB of sample data per first request in both arms. The per-stage totals can overlap and accumulate across partitions. The filesystem cache stayed in place across process restarts.
