# IPC byte cache on the final nightly server

Same `7a6675d` binary, six dense plus four sparse IPC SSTs, complete index coverage, and buffered merge runs. Both configurations agreed exactly with all 12 indexed reference outputs. Only Q06, Q07, and Q09 were timed. Range-result caching and selector caching were disabled.

| Query | HTTP warm mean, off → on (ms) | Warm IPC range stage, off → on (ms) | Warm IPC bytes actually fetched, off → on |
|---|---:|---:|---:|
| Q06 | 17.24 → 16.86 | 5.07 → 0.09 | 176,501 → 0 |
| Q07 | 16.88 → 15.85 | 22.10 → 0.15 | 205,161 → 0 |
| Q09 | 132.46 → 137.58 | 70.70 → 0.14 | 771,178 → 0 |

HTTP warm mean uses ten requests after two warmups. The IPC columns are means across four alternating-order measurements after three warmups. Stage times accumulate across tasks. Across those four warm stage requests Q09's HTTP median rose from 129.18 to 138.68 ms. Q06 was approximately flat and Q07 improved. The preferred server configuration leaves the experimental cache disabled.

A separate 15-second CPU profile completed 111 Q09 requests with the cache off
and 107 with it on. The native frame pipeline remained the dominant sampled
category in both profiles. The profile did not isolate a single cause of the
small end-to-end regression. [Q09 CPU shares](ipc-cache-q09-cpu.md)
