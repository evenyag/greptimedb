# Raw storage merge CPU on Q03 and Q11

Approximate CPU milliseconds per warm query on the verified `a251532` nightly,
using exclusive flamegraph leaves scaled by CPU measured in a separate request
batch. Allocation includes releases and pool accounting. The raw merge loop
contains inlined work that cannot be divided by these profiles.

| Query | Output assembly | Winner heap and key comparisons | Allocation, release and memory accounting | Raw merge loop | Prepared source and advancement | Other merge | Total merge |
|---|---:|---:|---:|---:|---:|---:|---:|
| Q03 | 1.82 | 7.91 | 15.18 | 13.25 | 5.13 | 4.38 | 47.67 |
| Q11 | 4.92 | 10.92 | 28.75 | 27.06 | 9.53 | 12.30 | 93.48 |

The heap and key comparison bucket is smaller than allocation and accounting.
The reader currently constructs per-block Arrow arrays, including an expanded
constant sequence and operation column when those encodings are used. Sharing a
constant sequence array alone previously changed retained-SST scan latency by
only 0.5–1.7%. A focused comparison should keep constants scalar through merge
and avoid per-block wrappers together, then verify ties, deletes and nulls
against the current reader before running the full query set.
