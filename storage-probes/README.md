# Narthex storage read probes

The optimized Mito probes ran on the benchmark host with the full replay idle.
The [storage experiment branch](https://github.com/evenyag/greptimedb/tree/poc/narthex-storage-hot-path)
contains the implementations. These results cover the named probe boundaries.

## Immutable decoded float payload reuse

The local reader replays one retained 69-million-row dense SST, restricting
each request to the named metric table. The cache uses the physical SST
generation, part and payload offset. It stores whole decoded float buffers
before query bounds are applied. The two arms use the same optimized binary,
source commit `0c733602` plus the local reader harness. The 64 MiB probe cache
is empty at process start. Compressed data continues through the existing
filesystem and page cache. Request measurements use ABBA process order.
First and warm measurements are means across two processes per arm.
Warm measurements use requests 3–12. Peak RSS is the maximum of both runs.

| Metric table | Rows | First request, control → cache | Warm mean, control → cache | Peak RSS, control → cache |
|---|---:|---:|---:|---:|
| 1036 | 865,280 | 73.19 → 94.23 ms | 47.26 → 29.33 ms | 30,804 → 39,068 KiB |
| 1037 | 432,640 | 43.33 → 48.23 ms | 28.30 → 14.99 ms | 28,332 → 32,344 KiB |

Rows agreed across all runs. Exact query values, stage costs, admission costs,
and the effect on HTTP latency belong to the end-to-end replay.

## Direct LastRow deduplication

See the [optimized merge and dedup probe](flat-merge-arrow-direct-results.md)
for exact output digests and latency. It covers both ordered and overlapping
sources with deletions.

## Primary-key gather by contiguous run

With primitive run gather and direct dedup already enabled in both arms,
the singleton-dictionary key gather reduced the ordered probe from
173.01 to 95.76 ms. The overlapping probe was 555.72 versus 556.71 ms.
Both workloads preserve the output digests and batch counts reported for
direct dedup. Times are pooled medians with seven samples from each ABBA arm.
The singleton-key fast path is optional in the server replay.

## Single-field raw adaptation

An optimized Arrow-only probe repeatedly converted a slice of a nullable
Float64 column into one raw series field. The existing Arrow cast and
temporary field vector measured 334–335 ns. A typed slice and inline single
field measured 92 ns. This excludes timestamps, key decoding, series
finalization, merge, and all other query work.
