Optimized local Mito merge and LastRow dedup microbench. Each arm processed
3,194,880 output rows, with identical batch counts and digests within each
workload. ABBA, seven timed samples per arm occurrence, median pooled per arm.

| Workload | Buffered merge + Arrow partition | Buffered merge + direct dedup | Output batches | Digest |
|---|---:|---:|---:|---|
| Ordered | 263.47 ms | 184.23 ms | 3170 | 920fe1cc2e612265 |
| Overlap | 625.70 ms | 544.73 ms | 3130 | cdef3c50b20888a3 |

This probe includes merge, delete handling, and output digest computation.
It does not include SST reads, PromQL evaluation, or HTTP.
