| Query | Arm | Total CPU ms | Sample scan and decode | Merge and dedup | Range evaluation | Scheduler and blocking I/O |
|---|---|---:|---:|---:|---:|---:|
| Q03 | control | 315.02 | 154.66 (49.1%) | 47.65 (15.1%) | 0.11 (0.0%) | 72.29 (22.9%) |
| Q03 | combined | 304.32 | 144.11 (47.4%) | 44.96 (14.8%) | 0.00 (0.0%) | 76.83 (25.2%) |
| Q11 | control | 689.90 | 200.42 (29.1%) | 86.24 (12.5%) | 251.85 (36.5%) | 90.70 (13.1%) |
| Q11 | combined | 609.86 | 188.37 (30.9%) | 96.61 (15.8%) | 156.22 (25.6%) | 109.35 (17.9%) |

Stage estimates apply exclusive flamegraph shares to CPU per request from a separate run.
The estimates are CPU time across workers. Inlined work can fall under its caller.
