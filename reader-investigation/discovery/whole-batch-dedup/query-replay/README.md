# Bulk merge and whole-batch discovery dedup server replay

The replay compares the routed nightly reference `0267fde` with nightly
`cdd67dc` in two configurations. The bulk arm enables the new float builder
and contiguous Put copy. The combined arm also skips whole duplicate index
batches. The two new arms share one binary. All arms use four workers, the
same constant-sequence SST fixture, and no selector or range result cache.

All 12 query responses matched the reference digests in each arm. The
representative routing preflight confirmed 3,174,400 raw merge rows per arm
for Q05 and Q11. The combined arm skipped four index batches for Q05 and six
for Q11. The reference and bulk arms skipped zero.

The reported latency uses ten warm requests per query and arm in each of
two opposite run orders. First request uses a fresh process with the
filesystem cache retained. The stage counters use a separate warm request
after three warmups. [All per-query timings and stages](discovery-dedup-bulk-summary.md)

| Query | Routed reference CPU (ms) | Bulk CPU (ms) | Combined CPU (ms) | VictoriaMetrics CPU (ms) |
|---|---:|---:|---:|---:|
| Q05 | 743.74 | 719.10 | 705.27 | 380.15 |
| Q11 | 730.48 | 701.69 | 694.45 | 261.32 |

CPU time is cgroup user plus system time per warm request, averaged over 20
requests. The combined arm improved the 12-query warm geometric mean by
2.6% in the paired replay. Warm latency remains 2.92× the retained
VictoriaMetrics baseline. Cross-session jitter makes the earlier 2.90×
number an unsuitable paired control.
