# Reuse decoded series index data on the routed build

The block arm enables column and block caching on nightly `cdd67dc`. This
stores immutable decoded dictionary and integer data before the query's
row selection. The selector and range result caches are disabled in both
arms. The block and control arms match all 12 query digests. Three queries
are timed in two opposite run orders, with ten warm requests per order.

| Query | Control warm (ms) | Decoded blocks warm (ms) | Index discovery stage (ms) | Control → cache CPU (ms/request) |
|---|---:|---:|---:|---:|
| Q05 | 227.09 | 220.13 | 13.39 → 9.58 | 737.76 → 735.17 |
| Q06 | 16.33 | 11.28 | 3.98 → 0.83 | 21.20 → 17.62 |
| Q11 | 220.05 | 215.86 | 19.06 → 11.57 | 718.30 → 712.17 |

Q06 retained about 2.1 MiB more cgroup anonymous memory at the end of its
CPU trial. Q05 retained about 15.6 MiB more and Q11 about 0.6 MiB more.
These differences include allocations outside the cache.

The column-only arm timed out on Q07 twice with the default load worker
count. Q07 completed in 52.33 ms with 16 load workers. The reproduced
configuration is experimental. A decoded cache miss can submit a page
load to the same bounded pool while the outer decode holds a worker.
The benchmark result does not justify enabling the cache until the
worker dependency is resolved and the patched binary has been replayed.
