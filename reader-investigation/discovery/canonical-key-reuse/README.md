# Reuse discovery keys when decoding stored sample keys

Source candidate 1993be8 on coalescing baseline ea6daf4. The test probe builds one optimized Mito library with an extra benchmark-only toggle for early reuse. Both arms retain the existing downstream canonical-key reuse. Scan and raw merge run over the saved Narthex SSTs after discovery.

| Table | Rows | Series | Control warm ms | Reuse warm ms | Change |
|---|---:|---:|---:|---:|---:|
| 1036 | 3,184,640 | 5,120 | 197.77 | 188.18 | -4.9% |
| 1126 | 6,359,040 | 10,240 | 390.70 | 368.64 | -5.6% |
| 1037 | 1,592,320 | 2,560 | 164.96 | 163.50 | -0.9% |
| 1040 | 3,184,640 | 5,120 | 198.80 | 188.00 | -5.4% |

Geometric mean of per-table latency ratios 0.9578.
Each arm uses 12 timed scans after two exact output checks. I/O counters match.
