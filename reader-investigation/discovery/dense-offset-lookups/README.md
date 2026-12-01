# Dense sample column offset lookup probes

Optimized standalone Rust compared the default integer HashMap with sorted entries, an ordered cursor, and binary-search fallback on miss. Requests skipped selected entries and periodically revisited an earlier offset. The probes checked the sum of retrieved values on every iteration. Sizes of 32, 128, and 384 entries represent small to medium read-ahead windows.

Lookup alone measured about 10.5–10.9 ns per column for HashMap and 3.2–4.9 ns for the ordered cursor. Including window allocation, construction from the same ordered input, and drop of cloned Arc payload handles gave 29–31 ns and 9–11 ns, respectively. The source layout must prove monotonic columns or explicitly index them. Measuring the real storage path also needs to include miss handling, content alignment and the reservation/fallback path.

Data is synthetic and the probes excluded I/O, decoding, and Arrow assembly. These results estimate the local cost of changing the lookup structure.

## Retained SST scan

The optimized Mito harness ran both variants on the same retained SSTs with the raw merge path enabled. Exact verification covered keys, timestamps, nullable float bits and series completion. Each median uses 12 timed scans in alternating arm order. Opening the scan and merge are included. Exact-key discovery, PromQL, and HTTP are outside the timer.

| Table | Rows | Series | Control | Ordered offsets |
|---|---:|---:|---:|---:|
| 1036 | 3,184,640 | 5,120 | 217.99 ms | 205.78 ms |
| 1126 | 6,359,040 | 10,240 | 435.71 ms | 413.14 ms |

All counts and verification digests matched across variants. [Candidate source](https://github.com/evenyag/greptimedb/commit/4547b2a).
