# Window bounds for regular retained samples

The retained dense descriptors show contiguous 30-second sampling across SST
boundaries for all examined series on tables 1036, 1038 and 1126. Q11 uses
table 1126 with a 30-second evaluation step. Query filtering and the current
retained state can still remove individual samples. The candidate checks the
actual retained timestamps before entering the fast path.

| Synthetic 611-window workload with the observed cadence | Cursor median | Advance by sample index median |
|---|---:|---:|
| Aligned complete | 2.822 µs | 1.418 µs |
| Shifted complete | 2.898 µs | 1.470 µs |
| Missing sample | 2.853 µs | 2.803 µs |

The probe comprises only eligibility and span preparation. It omits the
rate kernel, storage and the rest of the query. The extracted helper from
`3031353` matched the existing cursor spans across 134 boundary, gap and
regular cases, including timestamp overflow boundaries. The integrated
crate and server results are pending.
