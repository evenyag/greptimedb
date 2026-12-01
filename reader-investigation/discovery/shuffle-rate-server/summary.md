| Query | Control first / warm | Cursor on original first / warm | Cursor + rewritten first / warm | Parquet cache-on first / warm | VictoriaMetrics first / warm |
|---|---:|---:|---:|---:|---:|
| Q01 | 42.80 / 5.36 | 25.96 / 5.23 | 32.40 / 5.37 | 32.11 / 4.47 | 32.01 / 1.81 |
| Q02 | 130.46 / 64.21 | 134.10 / 71.23 | 117.32 / 62.39 | 333.26 / 84.57 | 90.70 / 36.38 |
| Q03 | 201.83 / 123.68 | 221.88 / 138.04 | 213.80 / 124.02 | 815.06 / 158.75 | 133.26 / 58.01 |
| Q04 | 128.03 / 69.59 | 120.31 / 74.72 | 121.88 / 65.55 | 338.48 / 86.90 | 71.96 / 38.98 |
| Q05 | 267.46 / 190.65 | 253.85 / 191.44 | 269.34 / 185.18 | 1535.81 / 241.45 | 211.37 / 147.51 |
| Q06 | 50.10 / 10.67 | 52.18 / 10.77 | 48.38 / 10.82 | 81.70 / 7.54 | 11.61 / 2.79 |
| Q07 | 92.24 / 11.01 | 86.15 / 10.91 | 113.23 / 10.92 | 80.10 / 9.18 | 39.05 / 2.64 |
| Q08 | 55.53 / 14.86 | 71.95 / 15.29 | 57.58 / 14.63 | 63.43 / 12.67 | 38.12 / 5.43 |
| Q09 | 271.67 / 60.93 | 310.71 / 62.33 | 313.38 / 62.25 | 3351.85 / 3108.52 | 73.51 / 19.17 |
| Q10 | 200.70 / 134.89 | 181.94 / 131.18 | 202.53 / 132.35 | 967.84 / 162.52 | 124.28 / 65.83 |
| Q11 | 319.66 / 185.50 | 308.15 / 179.85 | 292.87 / 178.10 | 1589.36 / 247.18 | 154.80 / 91.83 |
| Q12 | 47.50 / 7.97 | 49.56 / 9.17 | 41.45 / 8.26 | 47.35 / 6.83 | 19.02 / 2.90 |

- Cursor / control warm geometric-mean ratio 1.0334
- Rewritten / original warm geometric-mean ratio 0.9574
- Rewritten / control warm geometric-mean ratio 0.9894
- Rewritten / Parquet warm geometric-mean ratio 0.6878
- Rewritten / VictoriaMetrics warm geometric-mean ratio 2.3960

| Query | Control p50 / p95 | Cursor on original p50 / p95 | Cursor + rewritten p50 / p95 | Parquet cache-on p50 / p95 | VictoriaMetrics p50 / p95 |
|---|---:|---:|---:|---:|---:|
| Q01 | 5.27 / 5.93 | 5.12 / 5.93 | 5.30 / 5.97 | 4.47 / 4.64 | 1.24 / 3.90 |
| Q02 | 64.26 / 70.41 | 69.74 / 88.93 | 63.27 / 66.73 | 83.33 / 99.84 | 36.04 / 40.42 |
| Q03 | 123.97 / 129.21 | 136.66 / 147.24 | 124.07 / 130.13 | 158.90 / 164.55 | 57.95 / 60.43 |
| Q04 | 67.37 / 82.42 | 75.65 / 77.47 | 65.70 / 70.57 | 86.98 / 88.76 | 37.69 / 44.11 |
| Q05 | 189.89 / 195.66 | 184.71 / 231.26 | 184.15 / 189.49 | 241.96 / 247.34 | 147.12 / 151.60 |
| Q06 | 10.64 / 11.89 | 10.64 / 11.66 | 10.55 / 12.00 | 7.38 / 8.77 | 2.22 / 5.35 |
| Q07 | 10.89 / 12.38 | 10.74 / 11.54 | 10.55 / 12.28 | 9.21 / 9.71 | 2.01 / 4.77 |
| Q08 | 14.37 / 18.80 | 14.59 / 20.70 | 14.57 / 16.19 | 12.82 / 13.33 | 5.01 / 7.37 |
| Q09 | 59.91 / 69.26 | 60.85 / 72.57 | 61.17 / 66.95 | 3100.21 / 3240.34 | 18.56 / 21.93 |
| Q10 | 134.68 / 140.89 | 130.34 / 137.35 | 132.30 / 135.25 | 161.92 / 169.56 | 65.41 / 68.54 |
| Q11 | 183.80 / 193.95 | 178.55 / 192.19 | 177.18 / 183.24 | 246.25 / 251.59 | 91.51 / 95.11 |
| Q12 | 7.74 / 9.62 | 8.37 / 12.76 | 8.19 / 9.07 | 6.80 / 7.21 | 2.02 / 4.84 |

| Arm | First latency, forward / reverse geometric mean | Warm latency, forward / reverse geometric mean |
|---|---:|---:|
| Control | 130.84 / 105.19 | 39.09 / 38.69 |
| Cursor on original | 118.26 / 113.14 | 39.73 / 40.64 |
| Cursor + rewritten | 129.35 / 101.44 | 38.34 / 38.63 |
| VictoriaMetrics | 68.03 / 50.76 | 15.94 / 16.05 |

Times are in ms. First requests use a fresh server process. Filesystem caches are not flushed.
Run-order views expose residual differences in filesystem cache residency or host load.
VictoriaMetrics has result caching disabled. Parquet is the earlier range-cache-on reference.
Control, cursor, rewritten and VictoriaMetrics each use two run orders.

| Query | Arm | Request | Payload fetch | Decode | Float decode | Timestamp decode | Sequence decode | Operation decode | Raw merge pull | Warm CPU/request |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q03 | control | first | 167.50 | 70.22 | 36.63 | 3.58 | 1.69 | 1.35 | 421.05 | — |
| Q03 | control | warm | 11.54 | 67.50 | 36.53 | 3.61 | 1.70 | 1.41 | 173.60 | 288.26 |
| Q03 | combined-original | first | 88.22 | 116.60 | 84.92 | 3.48 | 1.65 | 1.35 | 357.19 | — |
| Q03 | combined-original | warm | 6.92 | 119.65 | 87.63 | 3.42 | 1.67 | 1.47 | 226.77 | 335.56 |
| Q03 | combined | first | 192.79 | 60.37 | 13.29 | 3.33 | 1.59 | 1.48 | 452.11 | — |
| Q03 | combined | warm | 10.40 | 66.74 | 14.25 | 3.64 | 1.67 | 1.39 | 194.05 | 288.03 |
| Q05 | control | first | 151.70 | 68.74 | 10.99 | 7.13 | 3.29 | 2.62 | 550.60 | — |
| Q05 | control | warm | 8.19 | 66.37 | 8.41 | 7.05 | 3.39 | 2.63 | 269.90 | 604.66 |
| Q05 | combined-original | first | 123.28 | 69.18 | 10.52 | 8.75 | 3.03 | 2.51 | 526.27 | — |
| Q05 | combined-original | warm | 10.55 | 73.58 | 17.28 | 6.70 | 3.37 | 2.73 | 276.66 | 588.97 |
| Q05 | combined | first | 225.23 | 70.07 | 9.36 | 8.52 | 3.02 | 2.65 | 640.01 | — |
| Q05 | combined | warm | 8.50 | 73.26 | 8.76 | 9.36 | 3.24 | 2.83 | 286.57 | 587.15 |
| Q10 | control | first | 105.19 | 48.84 | 6.47 | 5.38 | 2.38 | 2.04 | 404.46 | — |
| Q10 | control | warm | 7.57 | 60.82 | 6.68 | 10.40 | 2.55 | 2.07 | 215.08 | 433.65 |
| Q10 | combined-original | first | 79.20 | 53.17 | 7.65 | 5.45 | 4.17 | 2.05 | 374.81 | — |
| Q10 | combined-original | warm | 6.13 | 48.75 | 6.58 | 5.02 | 2.29 | 2.00 | 207.56 | 418.15 |
| Q10 | combined | first | 175.62 | 49.13 | 6.53 | 5.13 | 2.44 | 1.99 | 534.69 | — |
| Q10 | combined | warm | 9.62 | 59.44 | 9.13 | 5.64 | 2.33 | 2.06 | 241.76 | 419.10 |
| Q11 | control | first | 353.71 | 64.57 | 8.22 | 7.03 | 3.31 | 2.64 | 888.15 | — |
| Q11 | control | warm | 13.00 | 72.70 | 8.85 | 7.31 | 3.46 | 2.78 | 289.91 | 589.44 |
| Q11 | combined-original | first | 235.61 | 74.21 | 15.06 | 7.11 | 3.03 | 3.32 | 732.40 | — |
| Q11 | combined-original | warm | 13.03 | 71.44 | 10.89 | 7.11 | 5.19 | 2.75 | 289.87 | 561.60 |
| Q11 | combined | first | 317.89 | 63.03 | 8.24 | 6.71 | 3.00 | 2.65 | 856.11 | — |
| Q11 | combined | warm | 15.02 | 74.54 | 8.73 | 7.16 | 3.11 | 2.74 | 296.44 | 571.67 |

Stage times are cumulative across workers, and stages can overlap or include upstream work.
