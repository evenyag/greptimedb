| Query | Flat CPU (ms) | Raw output CPU (ms) | Combined CPU (ms) | VM CPU (ms) | Combined / VM active cores |
|---|---:|---:|---:|---:|---:|
| Q05 | 1150 | 809 | 746 | 380 | 3.10 / 2.54 |
| Q11 | 1120 | 783 | 725 | 261 | 3.11 / 2.96 |

CPU is cgroup user plus system time per request, averaged over 20 warm requests. Active cores are CPU time divided by wall time.
