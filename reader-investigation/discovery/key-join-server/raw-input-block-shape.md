# Dense block count and raw merge output

| Query | Blocks read | Output series | Output chunks | Rows | Dense input rows | Blocks per series |
|---|---:|---:|---:|---:|---:|---:|
| Q03 | 15,360 | 2,560 | 2,560 | 1,587,200 | 1,587,200 | 6.00 |
| Q05 | 30,720 | 5,120 | 5,120 | 3,174,400 | 3,174,400 | 6.00 |
| Q06 | 192 | 32 | 32 | 19,840 | 19,840 | 6.00 |
| Q07 | 192 | 32 | 32 | 19,840 | 19,840 | 6.00 |
| Q09 | 4,608 | 768 | 768 | 476,160 | 476,160 | 6.00 |
| Q10 | 23,040 | 3,840 | 3,840 | 2,380,800 | 2,380,800 | 6.00 |
| Q11 | 30,720 | 5,120 | 5,120 | 3,174,400 | 3,174,400 | 6.00 |

Every profiled query on the benchmark fixture averaged six dense blocks per emitted series. Counters establish the overall ratio, not the block count of each individual series. The output is one chunk per series. This supports focusing on aggregating multiple runs and reducing the per-block representation overhead.
