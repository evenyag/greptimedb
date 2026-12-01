# Immutable IPC range cache on the indexed database

Same nightly binary, fully indexed mixed-layout DB, buffered merge runs enabled, selector and range-result caches disabled. Both configurations matched all 12 reference results exactly. Only Q06 and Q07 were timed.

| Query | First request (ms) | Warm mean (ms) | Warm IPC range stage (ms) | Warm IPC fetched bytes |
|---|---:|---:|---:|---:|
| Q06 | 57.52 → 56.82 | 19.39 → 18.71 | 5.87 → 0.08 | 176,501 → 0 |
| Q07 | 57.01 → 52.80 | 18.96 → 17.10 | 26.57 → 0.14 | 205,161 → 0 |

Each timing cell compares cache off to cache on. First request follows process restart with the OS filesystem cache retained. Warm HTTP mean uses 10 requests after 2 warmups. Stage times sum across scan tasks from three independent replays with three warmups each. Cache-on had no IPC misses in those warm measurements. Warm Q07 improved about 10% in this trial, while Q06 improved about 4% and showed no clear change in the repeated warm stage requests. The result leaves the IPC byte cache experimental.
