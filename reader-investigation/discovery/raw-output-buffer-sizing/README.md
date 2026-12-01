# Raw merge output buffer sizing
The optimized allocation probe uses the release Arrow Float64Builder and the same Vec and Arrow bulk append operations as the raw merge writer. Inputs are synthetic run lengths. Each arm appends the same timestamps and values, and the probe verifies equality before timing.

At 622 rows over five runs, exact capacity reduced median chunk building time from 770 to 368 ns. Over variable runs, it reduced 837 to 342 ns. Over 26 short runs, it reduced 1,216 to 449 ns. Using only the first run length had a small or inconsistent effect. An exact final row count is generally unavailable to a streaming merge, so a bounded predictor needs actual scan measurements before integration.

## Retained SST scans

The hint was tested with one optimized Mito binary and only the capacity flag varied. Process peak RSS includes the entire probe. Exact digests, row counts and I/O counters matched. The warm geomean was flat, so the hint was excluded from the server candidate.

| Table | Rows | Series | Control warm ms | Reuse warm ms | Change |
|---|---:|---:|---:|---:|---:|
| 1036 | 3,184,640 | 5,120 | 186.73 | 189.84 | +1.7% |
| 1126 | 6,359,040 | 10,240 | 371.95 | 373.24 | +0.3% |
| 1037 | 1,592,320 | 2,560 | 164.61 | 161.29 | -2.0% |
| 1040 | 3,184,640 | 5,120 | 190.82 | 191.08 | +0.1% |

Geometric mean of per-table latency ratios 1.0002.
Each arm uses 12 timed scans after two exact output checks. I/O counters match.

| Table | Control peak RSS MiB | Hint peak RSS MiB |
|---|---:|---:|
| 1036 | 63.44 | 61.46 |
| 1126 | 93.13 | 84.94 |
| 1037 | 54.37 | 57.74 |
| 1040 | 58.61 | 63.45 |
