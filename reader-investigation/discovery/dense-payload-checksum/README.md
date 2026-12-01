# Dense sample payload checksum cost

Current dense payload references still carry XXH64 over stored bytes.
The retained SST audit reads the actual four column payloads per dense
block, using descriptor offsets and lengths. All stored digests matched
the bytes before timing. It measures hashing on resident payloads and
does not include file I/O, decoding, or memory reservation.

| Metric table | Stored ranges | Bytes | Median hash pass |
|---|---:|---:|---:|
| 1036 | 122,880 | 1,259,520 | 0.544 ms |
| 1038, Q03 | 61,440 | 13,072,033 | 1.551 ms |
| 1126, Q11 | 245,760 | 2,519,040 | 1.063 ms |

The matched server profiles show approximately 6.6 and 4.3 CPU ms in the
shared checksum symbol for Q03 and Q11, including any other call sites.
This measurement does not assign the full symbol time to sample payloads.
Dropping those hashes could save some work. The observed hashing cost is
small compared with storage scan and query execution on these cases.
