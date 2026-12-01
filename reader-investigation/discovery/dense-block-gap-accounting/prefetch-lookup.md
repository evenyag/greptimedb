# Duplicate lookups in the dense prefetch window

The borrowed block path checks that each projected payload is present, then
looks it up again while decoding. The second traversal resets the effective
search position for the same block and can cause another binary search.
The probe compares looking up the same two offsets again with retaining the
positions already found. It uses real projected timestamp and value offsets
and models complete 128-block prefetch windows. Both arms returned the same
aggregate positions at every trial.

| Table | Projected block entries | Repeated lookup | Retained positions |
|---|---:|---:|---:|
| 1036 | 30,720 | 0.378 ms | 0.074 ms |
| 1038 | 15,360 | 0.183 ms | 0.037 ms |
| 1126 | 61,440 | 0.782 ms | 0.151 ms |

Medians across 11 alternating optimized trials, normalized to a serial table
pass. This models positions only and excludes Bytes handles, failed lookups,
mixed projection, and concurrent server execution. The largest measured
saving is 0.63 ms per pass. Given the magnitude and the need to retain backing
buffers safely across reservation retries and boundary blocks, leave the reader
unchanged and give the combined range-evaluation replay priority.
