| Query | Narthex CPU | VictoriaMetrics CPU | Scan estimate | Merge estimate | Range evaluation estimate | Other estimate |
|---|---:|---:|---:|---:|---:|---:|
| Q05 | 745.95 | 380.15 | 203.04 | 119.32 | 234.02 | 189.58 |
| Q06 | 21.23 | 5.00 | 9.97 | 0.79 | 2.35 | 8.12 |
| Q10 | 531.11 | 200.48 | 143.65 | 89.54 | 173.23 | 124.69 |
| Q11 | 724.85 | 261.32 | 215.96 | 114.08 | 234.70 | 160.11 |

All units are CPU milliseconds per warm request. Estimates multiply exclusive
sample shares by independent cgroup measurements. Runtime and I/O scheduler
samples are in Other, which can include storage work. The estimates measure
CPU and do not predict latency savings on a parallel request.
