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
