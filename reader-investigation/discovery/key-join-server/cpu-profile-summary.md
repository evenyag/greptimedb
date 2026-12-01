| Query | Arm | Total CPU ms | Sample scan and decode | Merge and dedup | Range evaluation | Scheduler and blocking I/O |
|---|---|---:|---:|---:|---:|---:|
| Q03 | control | 299.46 | 136.80 (45.7%) | 46.88 (15.7%) | 0.00 (0.0%) | 77.11 (25.7%) |
| Q03 | combined | 288.77 | 128.57 (44.5%) | 47.67 (16.5%) | 0.00 (0.0%) | 73.42 (25.4%) |
| Q09 | control | 135.27 | 50.27 (37.2%) | 13.90 (10.3%) | 9.72 (7.2%) | 29.10 (21.5%) |
| Q09 | combined | 128.92 | 47.45 (36.8%) | 16.10 (12.5%) | 9.51 (7.4%) | 28.27 (21.9%) |
| Q11 | control | 610.11 | 192.11 (31.5%) | 90.42 (14.8%) | 165.88 (27.2%) | 94.43 (15.5%) |
| Q11 | combined | 587.93 | 160.21 (27.2%) | 93.48 (15.9%) | 158.05 (26.9%) | 112.39 (19.1%) |

Stage estimates apply exclusive flamegraph shares to CPU per request from a separate run.
The estimates are CPU time across workers. Inlined work can fall under its caller.
