# Narthex Q03 CPU baseline

Commit `cdd67dc` ran Q03 with bulk discovery and whole-batch dedup against the mixed-layout constant-sequence Kubernetes fixture. Range and selector result caches were disabled. After three warm-ups, 20 requests averaged 129.12 ms wall time and 309.46 CPU ms per request. The comparable [VictoriaMetrics run](../q03-vm-baseline/README.md) averaged 61.38 ms and 175.44 CPU ms.

| Narthex profile category | Exclusive sample share | Estimated CPU ms per request |
|---|---:|---:|
| Other sample reader operations | 26.0% | 80.5 |
| Scheduler and blocking I/O | 24.2% | 74.9 |
| Dense sample codec | 16.4% | 50.8 |
| Direct raw cursor merge and dedup | 8.5% | 26.3 |
| Other Mito merge | 6.0% | 18.6 |
| Native aggregation | 5.8% | 17.9 |
| Series-index reads | 2.1% | 6.5 |

The estimates combine cgroup CPU from one trial with exclusive flamegraph shares from another. The sampler groups by symbol and can attribute async polls to the scheduler when a hot operation is inlined. The detailed leaf table identifies sampled block-key and column-payload checksum work under the sample reader. These symbols account for 1.8% of samples in total. The remaining sample reader work spans per-block stream and read code, hash map operations, range bookkeeping, and Arrow assembly.
