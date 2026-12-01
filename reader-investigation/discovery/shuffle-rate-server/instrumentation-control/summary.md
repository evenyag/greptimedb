| Query | Narthex arm | Scan subtimers | Total CPU | Samples/index | Merge/dedup | Range evaluation | Framing/routing | Named timer bookkeeping |
|---|---|---|---:|---:|---:|---:|---:|---:|
| Q03 | control | off | 291.77 | 125.70 | 48.79 | 0.00 | 72.44 | 0.21 |
| Q03 | control | on | 300.71 | 134.04 | 52.20 | 0.00 | 68.46 | 2.10 |
| Q03 | combined-original | off | 335.73 | 182.54 | 47.58 | 0.00 | 66.36 | 0.67 |
| Q03 | combined-original | on | 344.93 | 193.25 | 46.41 | 0.00 | 63.80 | 4.49 |
| Q03 | combined | off | 284.31 | 124.87 | 50.09 | 0.00 | 68.73 | 0.42 |
| Q03 | combined | on | 300.52 | 129.61 | 51.15 | 0.00 | 75.21 | 4.37 |
| Q11 | control | off | 583.32 | 160.51 | 89.21 | 169.09 | 94.53 | 0.15 |
| Q11 | control | on | 611.33 | 165.73 | 100.80 | 167.48 | 106.36 | 3.17 |
| Q11 | combined-original | off | 560.86 | 157.10 | 90.56 | 136.57 | 107.45 | 1.02 |
| Q11 | combined-original | on | 588.58 | 176.94 | 96.60 | 140.41 | 107.75 | 6.97 |
| Q11 | combined | off | 561.25 | 160.65 | 84.55 | 149.13 | 100.88 | 2.77 |
| Q11 | combined | on | 591.96 | 178.77 | 93.58 | 143.92 | 105.03 | 7.74 |

CPU values are ms per request. Stage estimates multiply exclusive sample shares by measured
cgroup CPU under the same timer settings. Named bookkeeping is a subset of Samples/index.
