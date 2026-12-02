# Counters in the six-SST dense sample loop

The scalar Put path updates six named counters per emitted dense block.
The candidate accumulates them in fields and publishes the existing
counter labels when the stream's metrics are dropped. It also uses fields
for the corresponding key-only branch. This experiment uses the retained
six-SST block shapes, no compaction and no format change.

| Series | Blocks | Map updates | Fixed counters |
|---:|---:|---:|---:|
| 5,120 | 30,720 | 3.085 ms | 0.005 ms |
| 10,240 | 61,440 | 5.986 ms | 0.011 ms |

Optimized medians across 11 alternating trials. Both arms produced exact
counter totals. The standalone fixed-counter loop can vectorize, so these
figures estimate the map overhead in isolation. The server replay and
counter equivalence on the real fixture are pending.
