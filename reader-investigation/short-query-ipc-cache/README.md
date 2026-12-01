# Encoded IPC page cache on the routed reader

The four timing arms use nightly `0267fde`, the same constant-sequence
fixture, four query workers, and disabled selector and range result caches.
Only the encoded IPC page cache flag changes. Each warm mean is pooled
across ten timed requests in each of two opposite run orders. The stage
measurements come from separate warm requests after three warmups.

| Query | Warm baseline (ms) | Warm cache (ms) | Accumulated IPC range time (ms) | Storage bytes fetched by IPC |
|---|---:|---:|---:|---:|
| Q06 | 14.24 | 13.83 | 3.27 → 0.08 | 266,712 → 0 |
| Q07 | 13.08 | 13.25 | 8.03 → 0.14 | 369,056 → 0 |

The page cache removed these application-level reads from the measured
warm request while HTTP latency moved by less than half a millisecond.
Stage time is accumulated across workers and includes concurrent work.

A separate Q06 CPU run measured 21.23 ms per Narthex request and 5.00 ms
per VictoriaMetrics request. Series-index reads, scheduler and blocking I/O,
and query planning were 19.2%, 18.6%, and 13.0% of samples in the Narthex
flamegraph. Q10 consumed 531.11 ms CPU versus 200.48 ms in VictoriaMetrics.
PromQL range evaluation accounted for 32.6% of Q10 Narthex samples.
