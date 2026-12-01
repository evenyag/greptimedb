| Query | Arm | Wall ms/request | CPU ms/request | Effective cores | Anonymous MiB added | Peak cgroup MiB |
|---|---|---:|---:|---:|---:|---:|
| Q05 | VictoriaMetrics | 149.47 | 380.15 | 2.54 | — | — |
| Q05 | Buffered baseline | 605.71 | 2067.34 | 3.41 | — | — |
| Q05 | Storage control | 538.23 | 1851.80 | 3.44 | +142.4 | 254.7 |
| Q05 | Typed storage | 505.37 | 1712.08 | 3.39 | +156.9 | 250.7 |
| Q05 | Decoded float cache | 429.93 | 1436.76 | 3.34 | +178.3 | 283.5 |
| Q06 | VictoriaMetrics | 2.80 | 5.00 | 1.78 | — | — |
| Q06 | Buffered baseline | 17.36 | 31.49 | 1.81 | — | — |
| Q06 | Storage control | 16.73 | 30.24 | 1.81 | +40.3 | 145.3 |
| Q06 | Typed storage | 16.47 | 29.17 | 1.77 | +35.4 | 144.5 |
| Q06 | Decoded float cache | 15.90 | 27.58 | 1.73 | +33.4 | 147.5 |
| Q09 | VictoriaMetrics | 19.40 | 44.80 | 2.31 | — | — |
| Q09 | Buffered baseline | 134.59 | 348.73 | 2.59 | — | — |
| Q09 | Storage control | 120.01 | 306.52 | 2.55 | +162.1 | 269.5 |
| Q09 | Typed storage | 113.10 | 279.21 | 2.47 | +153.6 | 266.2 |
| Q09 | Decoded float cache | 107.22 | 256.29 | 2.39 | +193.6 | 288.5 |
| Q10 | VictoriaMetrics | 66.05 | 200.48 | 3.04 | — | — |
| Q10 | Buffered baseline | 321.90 | 1075.40 | 3.34 | — | — |
| Q10 | Storage control | 303.16 | 1014.92 | 3.35 | +127.3 | 222.5 |
| Q10 | Typed storage | 279.40 | 917.49 | 3.28 | +113.7 | 217.1 |
| Q10 | Decoded float cache | 232.55 | 748.15 | 3.22 | +151.2 | 249.8 |
| Q11 | VictoriaMetrics | 88.16 | 261.32 | 2.96 | — | — |
| Q11 | Buffered baseline | 569.89 | 1945.95 | 3.41 | — | — |
| Q11 | Storage control | 514.62 | 1756.39 | 3.41 | +184.2 | 287.9 |
| Q11 | Typed storage | 476.89 | 1609.47 | 3.37 | +168.8 | 285.6 |
| Q11 | Decoded float cache | 401.51 | 1342.26 | 3.34 | +209.5 | 313.1 |

Each trial covers 20 warm requests after three warmups. CPU covers the server cgroup.
Anonymous memory compares server startup with the end of the trial. Peak includes filesystem cache.
