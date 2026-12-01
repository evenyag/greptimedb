# Raw output from the existing flat merge

Both arms opened the same ten retained SSTs in the fully recoded fixture with row sequences preserved. Both used IPC page input, the existing merge winner tree and buffered runs. The control used typed interleave, key runs and flat dedup, then converted the result to raw chunks. The prototype uses the existing sorted batch cursors, resolves LastRow as rows pass the cursor and emits timestamps and values directly.

| Metric table | Rows | Series | Control median | Raw output median | Change |
|---|---:|---:|---:|---:|---:|
| Q05 metric | 3,184,640 | 5,120 | 331.17 ms | 278.37 ms | -15.9% |
| Q11 metric | 6,359,040 | 10,240 | 669.77 ms | 558.06 ms | -16.7% |

These optimized single-worker trials timed reader open, decode, existing pre-merge batch adaptation, merge, dedup and consumption of RawSeriesChunk. The Q11 test scans the full metric table, including series the query's labels would omit. Ten timed trials per arm ran in alternating blocks. Untimed runs matched the digest, which includes null presence, exact value bits, timestamps, full keys and per-series closure. The synthetic probe also matched conflicting ties, deletes and output batch boundaries.

The prototype still uses the input flat adapter. The next validation integrates raw output only where Mito's scan supports a single Float64 LastRow field and the same visibility, filter and label semantics.
