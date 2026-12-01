# Skip repeated series index batches before key encoding

The probe uses the three real series index artifacts in the constant-sequence
Narthex fixture. The production columnar series reader loads selected table
rows outside the timer. Timing covers the sparse exact-key encoding and
dedup loop, with a B-tree key set in place of the query candidate map and no
output-label construction. Runs alternate control, candidate, candidate,
and control in blocks of ten. Both arms produced identical sorted key
digests.

| Metric table | Unique exact keys | Baseline (ms) | Whole-batch check (ms) | Encoded bytes before → after | Batches skipped |
|---|---:|---:|---:|---:|---:|
| 1036 | 5,120 | 22.69 | 6.50 | 7,526,400 → 2,508,800 | 4 |
| 1126 | 10,240 | 33.54 | 14.04 | 14,453,760 → 4,817,920 | 6 |

The probe also checks an exact duplicate and a distinct series with the same
table ID and TSID. Only the exact duplicate is skipped. The query candidate
charges retained Arrow batches to the scan pool and caps temporary comparison
state at 8 MiB. The optimization compares all identity columns and their
schema, while row counts can differ. It works within one request.
