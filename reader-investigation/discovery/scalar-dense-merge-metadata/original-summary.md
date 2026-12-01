| Table | Rows | Series | Scalar blocks per scan | Arrow warm median | Scalar warm median | Change |
|---|---:|---:|---:|---:|---:|---:|
| 1036 | 3,184,640 | 5,120 | 0 | 220.82 | 220.15 | -0.30% |
| 1126 | 6,359,040 | 10,240 | 0 | 432.48 | 425.51 | -1.61% |

Times are in ms. Each arm has 12 timed scans and two exact verification scans.
The digest covers keys, timestamps, nullable Float64 bits and series completion.

| Table | Path | Sample metadata | Payload fetch | Exact key decode | Sample decode |
|---|---|---:|---:|---:|---:|
| 1036 | arrow | 29.98 | 34.92 | 1.25 | 35.92 |
| 1036 | scalar | 31.31 | 35.29 | 1.19 | 35.45 |
| 1126 | arrow | 57.85 | 67.42 | 2.64 | 70.32 |
| 1126 | scalar | 57.59 | 66.34 | 2.62 | 69.92 |

Stage times are cumulative instrumented durations. They may overlap.
