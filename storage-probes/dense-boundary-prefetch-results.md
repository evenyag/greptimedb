# Prefetch payloads for overlapping time blocks

The retained dense SST reader selected the middle 5/7 of the fixture's
time range. Both arms applied identical timestamp clipping and matched the
digest of output keys and Arrow buffers. The candidate coalesced other
projected columns with timestamps in the existing bounded read-ahead
window and avoided releasing the Zstd context when no additional read
was needed.

| Table | Output rows | First control → prefetch | Warm mean control → prefetch | Peak RSS control → prefetch |
|---|---:|---:|---:|---:|
| 1036 | 614,400 | 87.75 → 65.77 ms | 59.87 → 46.62 ms | 29,768 → 29,920 KiB |
| 1037 | 307,200 | 48.88 → 41.67 ms | 33.69 → 27.63 ms | 27,816 → 27,704 KiB |

ABBA order, with two process trials per arm and ten measured warm requests
per process. A descriptor inventory for table 1036 across the six dense
SSTs found 5,120 of 30,720 selected blocks clipped by a representative
five-minute-lookback range from the K8s replay. The fixture is intentionally
boundary-heavy. Whole-query speedup still requires the server replay.
