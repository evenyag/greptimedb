| Stage (ms) | Q05 flat | Q05 raw output | Q05 combined | Q11 flat | Q11 raw output | Q11 combined |
|---|---:|---:|---:|---:|---:|---:|
| HTTP latency | 353.60 | 284.21 | 241.55 | 356.44 | 253.78 | 237.51 |
| Series discovery | 13.38 | 12.82 | 13.36 | 16.98 | 17.37 | 17.85 |
| Sample metadata | 1.41 | 1.45 | 1.44 | 2.16 | 2.11 | 1.99 |
| Sample payload fetch | 21.61 | 25.90 | 19.40 | 27.88 | 23.12 | 22.69 |
| Sample decode | 81.75 | 73.13 | 71.57 | 83.74 | 70.64 | 66.66 |
| Sample adaptation | 52.46 | 50.35 | 0.04 | 53.34 | 40.26 | 0.05 |
| Flat merge including waits | 450.54 | — | — | 468.40 | — | — |
| Flat merge fetch | 319.55 | — | — | 339.67 | — | — |
| Flat merge initialization | 11.81 | — | — | 7.32 | — | — |
| Flat dedup | 60.18 | 0.00 | 0.00 | 60.92 | 0.00 | 0.00 |
| Raw merge including waits and dedup | — | 414.83 | 348.94 | — | 415.33 | 357.60 |

Each arm is one warm request after three warmups. Stage metrics accumulate across workers and can overlap.
