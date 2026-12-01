| Query | Arm | Total CPU ms | Sample scan and decode | Merge and dedup | Range evaluation | Series framing and repartition | Scheduler and blocking I/O |
|---|---|---:|---:|---:|---:|---:|---:|
| Q03 | control | 288.26 | 128.49 (44.6%) | 50.04 (17.4%) | 0.00 (0.0%) | 65.62 (22.8%) | 4.66 (1.6%) |
| Q03 | combined-original | 335.56 | 188.00 (56.0%) | 45.15 (13.5%) | 0.00 (0.0%) | 62.07 (18.5%) | 3.81 (1.1%) |
| Q03 | combined | 288.03 | 124.22 (43.1%) | 49.02 (17.0%) | 0.00 (0.0%) | 72.09 (25.0%) | 4.29 (1.5%) |
| Q11 | control | 589.44 | 159.80 (27.1%) | 97.19 (16.5%) | 161.48 (27.4%) | 102.55 (17.4%) | 3.83 (0.6%) |
| Q11 | combined-original | 561.60 | 168.84 (30.1%) | 92.17 (16.4%) | 133.98 (23.9%) | 102.81 (18.3%) | 2.07 (0.4%) |
| Q11 | combined | 571.67 | 172.64 (30.2%) | 90.37 (15.8%) | 138.98 (24.3%) | 101.43 (17.7%) | 2.80 (0.5%) |

Stage estimates apply exclusive flamegraph shares to CPU per request from a separate run.
The estimates are CPU time across workers. Inlined work can fall under its caller.
