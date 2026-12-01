| Query | HTTP latency | Series discovery | Sample metadata | Sample fetch | IPC range reads | Sample decode | Sample adaptation | Merge + dedup excl. fetch/init |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q05 | 655.64 / 613.39 | 20.60 / 13.50 | 160.35 / 1.56 | 459.42 / 74.17 | 0.79 / 1.51 | 383.11 / 446.29 | 91.27 / 96.55 | 328.95 / 344.03 |
| Q06 | 55.09 / 17.70 | 7.64 / 3.95 | 61.38 / 3.62 | 56.94 / 6.25 | 4.49 / 7.88 | 4.19 / 3.13 | 0.91 / 0.59 | 1.96 / 1.72 |
| Q09 | 265.24 / 126.33 | 28.06 / 16.87 | 375.86 / 42.88 | 670.25 / 12.97 | 2.52 / 67.30 | 47.49 / 39.54 | 14.06 / 11.59 | 48.74 / 48.45 |
| Q10 | 364.64 / 323.20 | 15.19 / 8.89 | 100.58 / 1.90 | 283.59 / 30.23 | 2.13 / 2.01 | 265.72 / 253.72 | 55.78 / 55.67 | 222.91 / 207.22 |
| Q11 | 660.14 / 593.57 | 24.35 / 17.61 | 254.32 / 3.67 | 700.40 / 61.65 | 0.61 / 1.40 | 373.90 / 385.41 | 99.04 / 87.65 | 329.24 / 346.02 |

Cells show process-cold / warm milliseconds. Stage times sum across scan tasks and can overlap. Merge + dedup excludes measured merge fetch and initialization time.
