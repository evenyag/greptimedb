# Nightly storage replay on the retained K8s workload

Source [`de06038`](https://github.com/evenyag/greptimedb/commit/de06038), with
a verified private-link transfer. The three configurations share the same
binary and six dense plus four sparse IPC SSTs. All three matched the value
digests, series labels, and timestamps of all 12 indexed Narthex queries.
The external-engine gate checks labels and evaluation timestamps. Warm
latency uses ten requests after two warmups. The first request follows a
server restart with the OS filesystem cache retained.

- [Full VictoriaMetrics, Parquet and Narthex comparison](scan-storage-all-engines.md)
- [Same-binary merge and dedup comparison](scan-storage-fast-vs-control.md)
- [Decoded float cache comparison](scan-storage-decoded-cache-vs-fast.md)
- [Server CPU and memory per query](scan-storage-cpu-and-memory.md)
- [Warm and first-pass latency with mixed queries](scan-storage-mixed.md)
- [Mixed-query latency, CPU and memory](scan-storage-mixed-cpu.md)
- [Q05 merge and dedup stages](scan-storage-merge-dedup-q5.md) and [Q05 decode subtimers](scan-storage-substages-q5.md)

Typed gather, singleton key gathering, and direct last-row dedup improved
all 12 warm means and lowered the geometric mean by 6.2% against the
same-binary control. The experimental 64 MiB decoded float cache lowered
the geometric mean a further 7.0% on warm requests and increased it 3.1%
on first requests. The cached configuration was 4.00× VictoriaMetrics
warm latency by geometric mean.

The decoded cache stores immutable whole float values by SST generation,
part and payload offset. It operates before time, visibility and label
filtering. The raw storage cache is distinct from query-result caching.
Both Narthex selector and range-result caches were disabled. VictoriaMetrics
used `-search.disableCache`. Parquet used its 512 MB range-result cache.

Stage timers accumulate across scan tasks. The merge compute estimate
subtracts upstream fetch and initialization. Q05 warm merge compute went
194.86 → 118.43 ms and dedup 145.91 → 67.24 ms. In separate instrumented
runs, the decoded cache hit all 30,720 requested float blocks on warm Q05,
and the decode timer moved 421.30 → 145.20 ms. Measured Q05 server CPU fell
1851.80 → 1712.08 → 1436.76 ms per warm request across the three arms.
