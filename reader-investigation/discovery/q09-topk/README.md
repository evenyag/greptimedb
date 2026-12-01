# Q09 topk experiment

| Q09 variant | Warm first order (ms) | Warm reverse order (ms) | Pooled warm mean (ms) |
| --- | ---: | ---: | ---: |
| original | 65.76 | 65.72 | 65.74 |
| simplified | 64.47 | 64.92 | 64.70 |

Both forms matched the verified baseline digests for all 12 queries. Q09 was the only changed expression. Warm means pool 20 requests per form across opposite arm orders. The original query remains the official benchmark.

EXPLAIN ANALYZE measured 267 µs of topk self compute. The coordinator many-to-one join still took 20–21 ms and reserved 31.3 MiB. The right-hand max stayed on the coordinator and took 2.7 ms in both variants.
