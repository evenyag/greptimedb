# Dense merge overlap and output allocation

The descriptor audit compared full exact keys and inclusive timestamp ranges
in the dense L1 parts for tables 1036 and 1126. All 15,360 series had six
strictly disjoint blocks in both the file-constant and original-sequence
fixtures. The audit excludes IPC files and says nothing about late-arriving or
overlapping input in other workloads.

An optimized output-assembly probe used the recorded block lengths with
synthetic timestamps and values. The incremental arm extends growing buffers
as the raw merge does. The staged arm retains shared input handles until the
series ends, then allocates exact capacity and gathers the values once.
The two arms produced identical timestamps and Float64 values.

| Table | Incremental median | Staged gather median | Modeled difference over all selected series |
|---|---:|---:|---:|
| 1036 | 689.77 ns/series | 327.52 ns/series | 1.85 ms |
| 1126 | 647.42 ns/series | 310.14 ns/series | 3.45 ms |

The probe omits query memory reservations, reader advancement, and decode.
Those costs can reduce the gain. Longer-lived input buffers also change memory
usage. This estimates the limited scope of the output allocation optimization
and does not justify mixing it into the current server replay.
