# Sample reader CPU after typed scan and scalar merge

Exclusive samples in the nightly profiles with scan subtimers disabled, as a
share of all captured CPU samples. The reader stream and block-read columns
include symbols in those functions and their compiler-generated closures, but
exclude named codec, cache, and merge symbols already attributed elsewhere.
They do not isolate individual source lines.

| Query | Reader stream | Block read | Payload checksum | Key decode | Other reader |
|---|---:|---:|---:|---:|---:|
| Q03 | 4.95% | 5.10% | 2.65% | 0.42% | 9.40% |
| Q11 | 4.38% | 3.81% | 0.82% | 0.64% | 8.73% |

The two reader functions are the largest identifiable groups in this bucket.
The payload checksum symbol is substantially larger on Q03 than on Q11.
The isolated checksum probe measured 1.55 and 1.06 ms per retained table pass
for tables 1038 and 1126 respectively, so checksum alone is too small to
explain the server gap. Those measurements have a different scope from the
server profile.

A targeted follow-up should split the stream's block dispatch and key selection
from per-block reservation, projection/range preparation, and buffer lookup.
The existing caller enables borrowed prefetched columns. It still walks
projected column descriptors, builds ranges and computes merged-gap accounting
before checking whether all buffers can be borrowed. Measure this setup
separately on retained blocks before changing the accounting.
