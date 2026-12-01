# Query parallelism on the four-vCPU benchmark host

Same final nightly binary, mixed DB, buffered merge runs, and disabled result and experimental IPC byte caches. The host exposes four hardware threads on two physical cores. Both configurations matched all 12 indexed reference outputs exactly. TQL ANALYZE confirmed SeriesScan used the requested partition count on Q06 and Q10.

| Query | 4 partitions warm mean (ms) | 2 partitions warm mean (ms) | 2 vs 4 | 4 / 2 partitions warm stage-request median (ms) |
|---|---:|---:|---:|---:|
| Q05 | 600.06 | 649.24 | +8.2% | 597.00 / 648.41 |
| Q06 | 17.06 | 18.77 | +10.0% | 17.65 / 19.77 |
| Q09 | 130.19 | 145.98 | +12.1% | 132.34 / 134.05 |
| Q10 | 323.58 | 351.08 | +8.5% | 322.80 / 346.48 |
| Q11 | 570.69 | 611.91 | +7.2% | 566.59 / 623.40 |

Warm mean uses ten requests after two warmups. Stage requests use four separate restarts, each with three warmups, and alternate configuration order. Reducing parallelism to two increased warm mean and first-request latency on all five queries.

## Four versus eight partitions

This follow-up reused the four-partition warm reference and alternated both arms for
four further stage requests after three warmups. Both arms passed the exact all-12
coverage gate. Q06 and Q10 also confirmed eight SeriesScan partitions in TQL ANALYZE.

| Query | 4 partitions warm mean (ms) | 8 partitions warm mean (ms) | 4 / 8 partitions warm stage-request median (ms) |
|---|---:|---:|---:|
| Q05 | 600.06 | 615.44 | 605.92 / 606.32 |
| Q06 | 17.06 | 18.38 | 18.14 / 18.82 |
| Q09 | 130.19 | 135.23 | 131.85 / 139.52 |
| Q10 | 323.58 | 327.88 | 322.58 / 327.62 |
| Q11 | 570.69 | 567.24 | 574.15 / 577.40 |

The eight-partition run changed Q11 little and increased warm mean latency on the other four queries. Four partitions remain the selected setting on this host.
