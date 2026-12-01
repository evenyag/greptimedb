| Query | VictoriaMetrics | Parquet | Prefix off | Prefix on | Warm change |
|---|---:|---:|---:|---:|---:|
| Q01 | 1.42 ms | 4.47 ms | 5.47 ms | 5.60 ms | +2.4% |
| Q02 | 36.19 ms | 84.57 ms | 94.63 ms | 103.43 ms | +9.3% |
| Q03 | 55.22 ms | 158.75 ms | 190.21 ms | 212.10 ms | +11.5% |
| Q04 | 37.61 ms | 86.90 ms | 99.81 ms | 107.82 ms | +8.0% |
| Q05 | 138.60 ms | 241.45 ms | 350.51 ms | 460.66 ms | +31.4% |
| Q06 | 2.23 ms | 7.54 ms | 15.77 ms | 15.78 ms | +0.0% |
| Q07 | 2.34 ms | 9.18 ms | 16.34 ms | 16.01 ms | -2.1% |
| Q08 | 5.76 ms | 12.67 ms | 16.87 ms | 17.73 ms | +5.1% |
| Q09 | 18.46 ms | 3108.52 ms | 99.02 ms | 107.35 ms | +8.4% |
| Q10 | 63.67 ms | 162.52 ms | 198.79 ms | 317.58 ms | +59.8% |
| Q11 | 86.19 ms | 247.18 ms | 350.65 ms | 450.97 ms | +28.6% |
| Q12 | 2.91 ms | 6.83 ms | 8.91 ms | 8.89 ms | -0.3% |

Geometric mean warm change +12.4%. Prefix-on latency is 4.18× VictoriaMetrics and 1.12× Parquet.
