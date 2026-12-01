| Query | Narthex warm ms | VM warm ms | Total CPU ms | Planning | Sample/index | Merge and dedup | Framing/routing | Scheduler/blocking |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q01 | 5.37 | 1.81 | 5.58 | 2.07 | 0.91 | 0.11 | 1.42 | 0.96 |
| Q06 | 10.82 | 2.79 | 17.40 | 2.40 | 5.92 | 0.84 | 2.96 | 1.50 |
| Q07 | 10.92 | 2.64 | 21.54 | 4.63 | 7.67 | 1.08 | 4.70 | 1.65 |
| Q12 | 8.26 | 2.90 | 11.15 | 2.48 | 3.61 | 0.56 | 2.04 | 1.46 |

CPU estimates scale exclusive flamegraph samples by independent request CPU totals.
Categories omit the rest of the HTTP and query pipeline. CPU spans workers and differs from wall latency.
