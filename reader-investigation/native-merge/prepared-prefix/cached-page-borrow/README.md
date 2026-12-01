# Borrowing cached dense sample pages

The same nightly binary, existing flat merge and fully recoded fixture were used for all arms. The only change was `MITO_BENCH_DENSE_BORROW_PAGES`, which retains the aligned page reservation across a dense prefetch window so its slices can be reused. Both arms matched all 12 query outputs exactly. Timing covered Q05 and Q11 with 10 warm measurements in both orders. First requests followed a process restart with the filesystem cache retained.

| Query | First request mean, copy → borrow | Warm mean, copy → borrow | Accumulated payload fetch | Accumulated copy |
|---|---:|---:|---:|---:|
| Q05 | 413.17 → 415.22 ms | 349.46 → 350.96 ms | 22.94 → 18.14 ms | 9.14 → 4.98 ms |
| Q11 | 429.04 → 430.87 ms | 345.81 → 349.30 ms | 31.05 → 21.31 ms | 13.86 → 5.97 ms |

Borrowing lowered accumulated fetch cost and did not lower either query's warm mean. The copy metric remains nonzero because other read paths continue to copy short-lived buffers. Keep the optimization experimental until a workload shows a wall-clock benefit.
