| Query | Arm | Total CPU ms | Sample scan and decode | Merge and dedup | Range evaluation | Scheduler and blocking I/O |
|---|---|---:|---:|---:|---:|---:|
| Q03 | control | 307.92 | 148.86 (48.3%) | 42.90 (13.9%) | 0.00 (0.0%) | 73.38 (23.8%) |
| Q03 | combined | 299.40 | 144.06 (48.1%) | 44.79 (15.0%) | 0.00 (0.0%) | 73.52 (24.6%) |
| Q11 | control | 607.10 | 185.88 (30.6%) | 87.88 (14.5%) | 156.79 (25.8%) | 113.24 (18.7%) |
| Q11 | combined | 603.62 | 182.24 (30.2%) | 86.30 (14.3%) | 162.02 (26.8%) | 105.74 (17.5%) |

Stage estimates apply exclusive flamegraph shares to CPU per request from a separate run.
The estimates are CPU time across workers. Inlined work can fall under its caller.
