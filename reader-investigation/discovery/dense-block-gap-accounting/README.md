# Per-block gap accounting on retained dense SST ranges

The current reader reuses two range vectors and computes merged bytes minus
requested bytes for memory accounting. The probe uses the production
coalescing function and compares it with summing the same accepted gaps in
one pass. It uses the stored timestamps and value payload ranges of the
constant-sequence fixture, where the query can take its sequence and operation
from block metadata. Every range pair produced the same exact byte count.

| Table | Projected block entries | Current | Single pass | Saved |
|---|---:|---:|---:|---:|
| 1036 | 30,720 | 0.261 ms | 0.081 ms | 0.181 ms |
| 1038 | 15,360 | 0.129 ms | 0.040 ms | 0.089 ms |
| 1126 | 61,440 | 0.541 ms | 0.160 ms | 0.381 ms |

Medians of 11 alternating trials, normalized to one serial pass through each
table. The probe was compiled with Rust 1.98.1 and `-O`. A release compile was
active elsewhere on the host. The experiment excludes descriptor decoding,
projection, payload lookup, reservations, and I/O. Even a complete removal of
gap accounting in isolation would recover less than 1 ms per retained table
pass. Keep the existing path and isolate a larger component before changing
production code.
