| Query | VictoriaMetrics | Parquet | Original codec | Adaptive codec | Warm change |
|---|---:|---:|---:|---:|---:|
| Q01 | 1.42 ms | 4.47 ms | 5.41 ms | 5.65 ms | +4.4% |
| Q02 | 36.19 ms | 84.57 ms | 109.88 ms | 93.13 ms | -15.2% |
| Q03 | 55.22 ms | 158.75 ms | 205.02 ms | 190.69 ms | -7.0% |
| Q04 | 37.61 ms | 86.90 ms | 108.33 ms | 101.82 ms | -6.0% |
| Q05 | 138.60 ms | 241.45 ms | 423.09 ms | 356.31 ms | -15.8% |
| Q06 | 2.23 ms | 7.54 ms | 16.11 ms | 15.40 ms | -4.4% |
| Q07 | 2.34 ms | 9.18 ms | 15.89 ms | 15.55 ms | -2.1% |
| Q08 | 5.76 ms | 12.67 ms | 17.98 ms | 16.69 ms | -7.2% |
| Q09 | 18.46 ms | 3108.52 ms | 103.37 ms | 98.81 ms | -4.4% |
| Q10 | 63.67 ms | 162.52 ms | 245.12 ms | 201.18 ms | -17.9% |
| Q11 | 86.19 ms | 247.18 ms | 421.52 ms | 347.66 ms | -17.5% |
| Q12 | 2.91 ms | 6.83 ms | 9.03 ms | 8.77 ms | -3.0% |

Geometric mean warm change -8.3%. Adaptive-codec latency is 3.71× VictoriaMetrics and 0.99× Parquet.
