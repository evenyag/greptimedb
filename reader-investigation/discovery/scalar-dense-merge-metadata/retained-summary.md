| Table | Rows | Series | Scalar blocks per scan | Arrow warm median | Scalar warm median | Change |
|---|---:|---:|---:|---:|---:|---:|
| 1036 | 3,184,640 | 5,120 | 30,720 | 192.16 | 175.93 | -8.45% |
| 1126 | 6,359,040 | 10,240 | 61,440 | 386.95 | 344.54 | -10.96% |

Times are in ms. Each arm has 12 timed scans and two exact verification scans.
The digest covers keys, timestamps, nullable Float64 bits and series completion.

| Table | Path | Sample metadata | Payload fetch | Exact key decode | Sample decode |
|---|---|---:|---:|---:|---:|
| 1036 | arrow | 29.30 | 20.04 | 1.21 | 28.15 |
| 1036 | scalar | 29.96 | 19.99 | 1.20 | 21.05 |
| 1126 | arrow | 56.88 | 40.22 | 2.60 | 57.23 |
| 1126 | scalar | 58.18 | 39.82 | 2.61 | 41.78 |

Stage times are cumulative instrumented durations. They may overlap.
