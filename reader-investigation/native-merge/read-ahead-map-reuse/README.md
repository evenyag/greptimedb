# Sample read-ahead offset map reuse

The candidate clears the offset map between read-ahead windows and reuses
its allocation. Both arms use the same exact key selection, direct dense
input, raw output, shared 512 MiB scan and merge pool, and original sequence
SST fixture. The probe uses the same SST inventory as the direct dense
input experiment. There are ten optimized single-worker timed repetitions
per arm. The output digests match for both tables.

| Metric table | Rows | Control median (ms) | Candidate median (ms) | Change |
|---|---:|---:|---:|---:|
| 1036 | 3,184,640 | 263.74 | 263.98 | +0.1% |
| 1126 | 6,359,040 | 529.69 | 522.49 | -1.4% |

The latency effect was small on both fixtures. This change is not included
in the next server benchmark.
