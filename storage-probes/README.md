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

## Direct reads from the dense read-ahead window

A same-binary check on the retained SST borrowed already charged compressed
bytes instead of cloning their handles into a second map. Table 1036 first
and warm mean were **73.05 → 61.43 ms** and **45.77 → 43.47 ms**. Table 1037
first and warm mean were **42.58 → 39.83 ms** and **27.36 → 25.93 ms**. Row
counts matched. Peak RSS changed by 116 and 408 KiB respectively.

## Dedup boundary and native metrics

Retaining only the previous row's key and timestamp preserved output
digests, including overlapping input with deletes. Ordered merge + dedup
was **95.53 → 93.95 ms** and the overlap probe **542.76 → 541.65 ms**.
These comparisons use all preceding typed merge and direct dedup flags.

The PromQL follow-up's profiles attribute about 3% of sampled Q09 CPU to
counting valid values for native node metrics. Counting Arrow validity
bits by dense segment preserves missing samples and counts valid NaNs.
The optimized PromQL regression suite passed 1,415 tests, with one
existing histogram NaN sign-bit difference filtered out and one ignored.

## Batched OpenDAL reads for sparse IPC groups

The probe selected evenly spaced IDs from one retained 200,000-row sparse
IPC SST. Both arms ran the same binary and matched the exact-key and Arrow
buffer digest. Eight IDs issued one batched range request per replay,
reducing first read **1.75 → 0.87 ms** and warm mean **1.15 → 0.43 ms**.
The 32-ID case exceeded the group window cap and stayed near **1.9 ms** in
both arms. Each arm ran twice in ABBA order. Query-level gains depend on
group sizes and the number and distribution of selected IDs per partition.

## Sequence delta decoding and compact merge selection

On 5,120 retained dense sequence frames, the fixed-stride decoder took
**1.74–1.84 ms** versus **2.75–2.93 ms** for generic varints. Every decoded
sequence matched. Three-byte strides validate both continuation bytes
and the terminator, and mixed-width bodies with the same total length
fall back to ordinary varints. The reader will test this
[codec change](https://github.com/evenyag/greptimedb/commit/a009a95)
against the full query suite.

Keeping every merge selection as a run through Arrow assembly was slower:
**96.76 → 101.49 ms** ordered and **546.45 → 559.04 ms** overlapping.
Output digests and batch counts matched. The server candidate keeps the
previous typed gather and singleton dictionary optimizations.
