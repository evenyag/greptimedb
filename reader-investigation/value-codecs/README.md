# Dense value codec replay

Both fixtures came from retained mixed-layout L1 SSTs. All three rewriters used the same optimized Mito binary, source rows and dense writer settings. The adaptive writer stores an exact integer start and step where Float64 bits round-trip. For other values it tries LZ4HC and stores the encoded bytes raw if compression saves less than 10% or the input has fewer than 128 bytes.

The warm scan is the median after discarding the first of 12 runs. The timer includes native Mito sample iteration and excludes reader open, final digest verification and PromQL. The rewrite includes the full source SST read and target SST write. No query result or decoded-float cache was enabled. The scan digests include all projected Arrow buffers and exact keys.

| 69M-row SST | Zstd | LZ4HC with raw fallback | Adaptive with linear encoding |
|---|---:|---:|---:|
| SST size | 633.15 MB | 651.88 MB | 604.00 MB |
| Rewrite | 17.80 s | 19.35 s | 16.02 s |
| Table 1036 full scan, 865,280 rows | 44.01 ms | 32.41 ms | 24.01 ms |
| Table 1037 full scan, 432,640 rows | 25.87 ms | 16.95 ms | 16.53 ms |
| Table 1040 full scan, 865,280 rows | 43.19 ms | 34.42 ms | 22.60 ms |
| Table 1036 scattered 32 series, 5,408 rows | 0.476 ms | 0.408 ms | 0.353 ms |
| Table 1036 one series, 169 rows | 26 µs | 21 µs | 19 µs |

The 10M-row SST shrank from 304.24 MB to 286.79 MB. Its rewrite took 6.13 and 6.14 s respectively. Table 1036 scan latency fell from 22.56 to 17.99 ms, and Table 1037 was effectively unchanged at 9.60 and 9.65 ms.
