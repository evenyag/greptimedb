| Query | First request control → IPC byte cache (ms) | Warm control → IPC byte cache (ms) |
|---|---:|---:|
| Q05 | 851.83 → 857.88 | 778.64 → 774.90 |
| Q06 | 76.80 → 72.71 | 31.61 → 31.21 |
| Q09 | 312.51 → 315.50 | 228.41 → 195.01 |

Median of three measured requests in each arm. Control ran first in each pair. Each first request followed a server restart
with the OS filesystem cache retained. Each warm measurement followed three warmups.
